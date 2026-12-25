# Mail command terminal evidence

Output of the real `agent-wake` command, captured by [capture.py](capture.py) on Linux
against a throwaway PostgreSQL 17. The Claude Code session behind the message socket is a
stand-in, so these screens show the command and the receiver, not a live client.

| Screen | States exercised |
|---|---|
| [Help](01-help.png) | Top level, `send`, `session` |
| [Send and answer](02-send-and-answer.png) | Two sessions recorded, a message delivered, listed, handled, and seen as finished by its sender; health |
| [Refused](03-refused.png) | Unknown session, bad address, bad origin, a used id, a message sent elsewhere, a second receiver |
| [Waiting and retire](04-waiting-and-retire.png) | A stopped session, a client without a door, a refused and an accepted retire, mail to a retired name, a late host |
| [Database down](05-database-down.png) | `send` after 30 seconds without a server, and `health` |
