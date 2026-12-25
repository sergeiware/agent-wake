/**
 * agent-wake door for Pi: lets a program on this host hand an idle session a message.
 *
 * Runs inside the Pi process. Set AGENT_WAKE_SESSION to the session's launch name and load
 * it with `pi --extension pi_door.ts`. It listens on
 * ${XDG_STATE_HOME:-~/.local/state}/agent-wake/pi/<launch name>.sock (mode 0600).
 *
 * One connection carries one JSON line {"id","text"} and gets one line back,
 * {"accepted":true|false,"reason":"...","session_id":"..."}. "accepted" means Pi has taken the
 * message, not that the model has answered. "session_id" is Pi's own id for the session, the
 * one in its transcript's header. The id is stored in Pi's transcript as details.id of a
 * custom_message entry, and that entry is the only record: the door keeps no state on disk.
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
const READ_TIMEOUT_MS = 5_000;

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
	// Ids Pi has taken but not yet written to the transcript: queued behind a running turn.
	const queued = new Set<string>();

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

	function accept(line: string, ctx: ExtensionContext): Reply {
		let message: { id?: unknown; text?: unknown } | null;
		try {
			message = JSON.parse(line);
		} catch {
			return { accepted: false, reason: "invalid-json" };
		}
		const id = message?.id;
		const text = message?.text;
		if (typeof id !== "string" || !id || id.length > MAX_ID_LENGTH) {
			return { accepted: false, reason: "invalid-id" };
		}
		if (typeof text !== "string" || !text.trim()) {
			return { accepted: false, reason: "invalid-text" };
		}
		const idle = ctx.isIdle();
		// An idle session has no queue, so an unrecorded id there was dropped (the user
		// pressed Escape) and may be sent again.
		if (isRecorded(ctx, id) || (!idle && queued.has(id))) {
			return { accepted: true, reason: "duplicate" };
		}
		queued.add(id);
		pi.sendMessage(
			{ customType: CUSTOM_TYPE, content: text, display: true, details: { id } },
			{ triggerTurn: true, deliverAs: "followUp" },
		);
		return { accepted: true, reason: idle ? "started" : "queued" };
	}

	function serve(connection: net.Socket, ctx: ExtensionContext): void {
		const chunks: Buffer[] = [];
		let size = 0;
		let answered = false;
		const answer = (reply: Reply) => {
			if (answered) return;
			answered = true;
			const session_id = ctx.sessionManager.getSessionId();
			connection.end(`${JSON.stringify({ ...reply, session_id })}\n`, () => connection.destroy());
		};
		connection.on("error", () => connection.destroy());
		connection.setTimeout(READ_TIMEOUT_MS, () => answer({ accepted: false, reason: "timeout" }));
		connection.on("data", (chunk) => {
			if (answered) return;
			const end = chunk.indexOf(10);
			const part = end < 0 ? chunk : chunk.subarray(0, end);
			size += part.length;
			if (size > MAX_LINE_BYTES) return answer({ accepted: false, reason: "too-large" });
			chunks.push(part);
			if (end < 0) return;
			try {
				answer(accept(Buffer.concat(chunks).toString("utf8"), ctx));
			} catch {
				answer({ accepted: false, reason: "pi-error" });
			}
		});
	}

	pi.on("session_start", async (_event, ctx) => {
		const name = process.env.AGENT_WAKE_SESSION;
		if (!name || (ctx.mode !== "tui" && ctx.mode !== "rpc")) return;
		const refuse = (why: string) => ctx.ui.notify(`agent-wake door closed: ${why}`, "error");
		if (process.platform === "win32") return refuse("Windows is not supported");
		if (!NAME.test(name)) return refuse("AGENT_WAKE_SESSION is not a valid session name");

		const file = socketPath(name);
		const listener = net.createServer((connection) => serve(connection, ctx));
		try {
			fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
			if (fs.existsSync(file)) {
				if (await isServed(file)) return refuse("another session already uses this name");
				fs.unlinkSync(file);
			}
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
			server = listener;
		} catch (error) {
			refuse((error as Error).message);
		}
	});

	pi.on("agent_settled", async () => queued.clear());

	pi.on("session_shutdown", async () => {
		// close() also removes the socket file.
		server?.close();
		server = undefined;
	});
}
