/**
 * agent-wake door for Pi: lets a program on this host hand an idle session a message.
 *
 * Runs inside the Pi process. Set AGENT_WAKE_SESSION to the session's launch name and load
 * it with `pi --extension pi_door.ts`. It listens on
 * ${XDG_STATE_HOME:-~/.local/state}/agent-wake/pi/<launch name>.sock (mode 0600).
 *
 * One connection carries one JSON line {"id","text"} and gets one line back,
 * {"accepted":true|false,"reason":"...","session_id":"..."}. "accepted" means the door has taken
 * the message, not that the model has answered. "session_id" is Pi's own id for the session,
 * the one in its transcript's header.
 *
 * The door gives Pi one message at a time, and only while Pi is idle. Pi's own follow-up queue
 * is not used: Escape empties it, /compact and an RPC abort leave it full, and an extension
 * cannot tell which happened. The id is stored in Pi's transcript as details.id of a
 * custom_message entry. That entry is the proof of delivery; the door keeps nothing on disk.
 */

import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

const CUSTOM_TYPE = "agent-wake";
const NAME = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;
const MAX_LINE_BYTES = 1024 * 1024;
const MAX_ID_LENGTH = 256;
const MAX_HELD = 5;
const MAX_PATH_BYTES = process.platform === "linux" ? 107 : 103;
const READ_DEADLINE_MS = 5_000;
const CLOSE_DEADLINE_MS = 8_000;
const NAME_RETRY_MS = 2_000;
const HAND_OVER_RETRY_MS = 250;
// How long a handed-over message may stay out of the transcript before it is given to Pi again.
const START_LIMIT_MS = 5_000;
const HELD_BACK_LIMIT_MS = 600_000;
// Every control character except tab and newline: the terminal would obey them.
const CONTROL = /[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g;

type Message = {
	id: string;
	text: string;
	/** When it was handed to Pi, or undefined while the door still holds it. */
	sentAt?: number;
	/** Handed over during agent_settled; Pi starts its run once every settled handler is done. */
	heldBack?: boolean;
};
type Reply = { accepted: boolean; reason: string };

function socketPath(name: string): string {
	const state = process.env.XDG_STATE_HOME || path.join(os.homedir(), ".local", "state");
	return path.join(state, "agent-wake", "pi", `${name}.sock`);
}

function isServed(file: string): Promise<boolean> {
	return new Promise((resolve) => {
		const probe = net.connect(file);
		probe.once("connect", () => {
			probe.destroy();
			resolve(true);
		});
		probe.once("error", () => resolve(false));
	});
}

export default function (pi: ExtensionAPI) {
	let server: net.Server | undefined;
	let nameTimer: NodeJS.Timeout | undefined;
	let handOverTimer: NodeJS.Timeout | undefined;
	let running = false;
	let closed = false;
	const connections = new Set<net.Socket>();
	// Accepted messages that are not in the transcript yet. Only the first can be with Pi.
	const held: Message[] = [];

	function isRecorded(ctx: ExtensionContext, id: string): boolean {
		return ctx.sessionManager
			.getEntries()
			.some(
				(entry) =>
					entry.type === "custom_message" &&
					entry.customType === CUSTOM_TYPE &&
					(entry.details as { id?: unknown } | undefined)?.id === id,
			);
	}

	function handOverLater(ctx: ExtensionContext, delay: number): void {
		clearTimeout(handOverTimer);
		handOverTimer = setTimeout(() => {
			try {
				handOver(ctx);
			} catch {
				handOverLater(ctx, HAND_OVER_RETRY_MS);
			}
		}, delay);
	}

	function forgetDelivered(ctx: ExtensionContext): void {
		if (held[0]?.sentAt !== undefined && isRecorded(ctx, held[0].id)) held.shift();
	}

	/** Give Pi the first held message if Pi can start a turn for it now. */
	function handOver(ctx: ExtensionContext): void {
		forgetDelivered(ctx);
		const next = held[0];
		if (!next || running) return; // agent_settled calls again after the run
		const onItsWay =
			next.sentAt !== undefined &&
			Date.now() - next.sentAt < (next.heldBack ? HELD_BACK_LIMIT_MS : START_LIMIT_MS);
		// Not idle without a run: Pi is compacting, or is about to start one.
		if (onItsWay || !ctx.isIdle()) return handOverLater(ctx, HAND_OVER_RETRY_MS);
		pi.sendMessage(
			{ customType: CUSTOM_TYPE, content: next.text, display: true, details: { id: next.id } },
			{ triggerTurn: true, deliverAs: "followUp" },
		);
		next.sentAt = Date.now();
		// Pi is busy at once with a message it starts, and still idle with one it holds back.
		next.heldBack = ctx.isIdle();
		handOverLater(ctx, HAND_OVER_RETRY_MS);
	}

	function accept(line: string, ctx: ExtensionContext): Reply {
		let input: { id?: unknown; text?: unknown } | null;
		try {
			input = JSON.parse(line);
		} catch {
			return { accepted: false, reason: "invalid-json" };
		}
		const id = input?.id;
		if (typeof id !== "string" || !id || id.length > MAX_ID_LENGTH) {
			return { accepted: false, reason: "invalid-id" };
		}
		const text = typeof input?.text === "string" ? input.text.replace(CONTROL, "") : "";
		if (!text.trim()) return { accepted: false, reason: "invalid-text" };
		forgetDelivered(ctx);
		if (held.some((message) => message.id === id) || isRecorded(ctx, id)) {
			return { accepted: true, reason: "duplicate" };
		}
		if (held.length >= MAX_HELD) return { accepted: false, reason: "full" };
		const message: Message = { id, text };
		held.push(message);
		try {
			handOver(ctx);
		} catch (error) {
			if (held[0] === message) {
				held.shift();
				throw error;
			}
			handOverLater(ctx, HAND_OVER_RETRY_MS);
		}
		return { accepted: true, reason: message.sentAt === undefined ? "queued" : "started" };
	}

	function serve(connection: net.Socket, ctx: ExtensionContext): void {
		const session_id = ctx.sessionManager.getSessionId();
		const chunks: Buffer[] = [];
		let size = 0;
		let answered = false;
		const answer = (reply: Reply) => {
			if (answered) return;
			answered = true;
			connection.end(`${JSON.stringify({ ...reply, session_id })}\n`);
		};
		const answerLine = () => {
			try {
				answer(accept(Buffer.concat(chunks).toString("utf8"), ctx));
			} catch {
				answer({ accepted: false, reason: "pi-error" });
			}
		};
		const readDeadline = setTimeout(
			() => answer({ accepted: false, reason: "timeout" }),
			READ_DEADLINE_MS,
		);
		const closeDeadline = setTimeout(() => connection.destroy(), CLOSE_DEADLINE_MS);
		connections.add(connection);
		connection.on("close", () => {
			clearTimeout(readDeadline);
			clearTimeout(closeDeadline);
			connections.delete(connection);
		});
		connection.on("error", () => connection.destroy());
		connection.on("data", (chunk) => {
			if (answered) return; // read on, so a sender still writing gets the answer
			const end = chunk.indexOf(10);
			const part = end < 0 ? chunk : chunk.subarray(0, end);
			size += part.length;
			if (size > MAX_LINE_BYTES) return answer({ accepted: false, reason: "too-large" });
			chunks.push(part);
			if (end >= 0) answerLine();
		});
		connection.on("end", () => {
			if (!answered) answerLine();
		});
	}

	/** Listen on the session's socket. Returns why it cannot, and whether that may pass. */
	async function open(
		file: string,
		ctx: ExtensionContext,
	): Promise<{ why: string; retry: boolean } | undefined> {
		fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
		const found = fs.lstatSync(file, { throwIfNoEntry: false });
		if (found && !found.isSocket()) {
			return { why: `${file} is not a socket`, retry: false };
		}
		if (found) {
			const inUse = { why: "another session already uses this name", retry: true };
			if (await isServed(file)) return inUse;
			const now = fs.lstatSync(file, { throwIfNoEntry: false });
			if (now && now.ino !== found.ino) return inUse;
			if (closed) return;
			fs.rmSync(file, { force: true });
		}
		const listener = net.createServer({ allowHalfOpen: true }, (connection) =>
			serve(connection, ctx),
		);
		await new Promise<void>((resolve, reject) => {
			listener.once("error", reject);
			// The socket is created inside listen(), so it is never open to other users.
			const umask = process.umask(0o177);
			try {
				listener.listen(file, resolve);
			} finally {
				process.umask(umask);
			}
		});
		if (closed) listener.close();
		else server = listener;
	}

	pi.on("session_start", async (_event, ctx) => {
		const name = process.env.AGENT_WAKE_SESSION;
		if (!name || (ctx.mode !== "tui" && ctx.mode !== "rpc")) return;
		const refuse = (why: string) => ctx.ui.notify(`agent-wake door closed: ${why}`, "error");
		if (process.platform === "win32") return refuse("Windows is not supported");
		if (!NAME.test(name)) return refuse("AGENT_WAKE_SESSION is not a valid session name");
		const file = socketPath(name);
		// Beyond the system limit a shortened path would be opened without an error.
		if (Buffer.byteLength(file) > MAX_PATH_BYTES) {
			return refuse(`the socket path is longer than ${MAX_PATH_BYTES} bytes: ${file}`);
		}

		let told = "";
		const attempt = async () => {
			let problem: { why: string; retry: boolean } | undefined;
			try {
				problem = await open(file, ctx);
			} catch (error) {
				problem = { why: (error as Error).message, retry: true };
			}
			if (!problem || closed) return;
			if (problem.why !== told) refuse(problem.why);
			told = problem.why;
			if (problem.retry) nameTimer = setTimeout(attempt, NAME_RETRY_MS);
		};
		await attempt();
	});

	pi.on("agent_start", async () => {
		running = true;
	});

	pi.on("before_agent_start", async (event) => {
		if (event.messageType !== "custom" || event.message.customType !== CUSTOM_TYPE) return;
		const id = (event.message.details as { id?: unknown } | undefined)?.id;
		if (held[0]?.id === id) held[0].heldBack = false;
	});

	pi.on("agent_settled", async (event, ctx) => {
		running = false;
		// After an abort, let what caused it go first: /compact stops the run before it compacts.
		if (event.aborted) return handOverLater(ctx, 0);
		try {
			handOver(ctx);
		} catch {
			handOverLater(ctx, HAND_OVER_RETRY_MS);
		}
	});

	pi.on("session_shutdown", async () => {
		closed = true;
		clearTimeout(nameTimer);
		clearTimeout(handOverTimer);
		held.length = 0;
		// close() also removes the socket file.
		server?.close();
		// A connection still open would outlive the session its context belongs to.
		for (const connection of connections) connection.destroy();
	});
}
