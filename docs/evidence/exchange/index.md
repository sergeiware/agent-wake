# Exchange between two groups, terminal evidence

Output of the real `agent-wake` command and two running exchangers, captured by
[capture.py](capture.py) on Linux. The databases, the git repository and the content check
are throwaway stand-ins. No receiver runs, so only the far host counts as received for.

| Screen | States exercised |
|---|---|
| [Send and answer](01-send-and-answer.png) | Health before and while the exchange runs, an urgent send, a send the content check refuses, the message on the other side, `done`, the sender seeing it finished, and a message the exchanger refused shown as closed with its reason |
| [Help](02-help-and-off.png) | `exchange` and `send` help |
