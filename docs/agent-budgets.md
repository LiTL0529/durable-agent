# Agent budgets and concurrency

Optional research-agent input fields:

- `maxTotalTokens` stops before the next model step once confirmed usage reaches the limit.
  A single response may exceed it. Missing usage is counted separately. This is not a billing cap.
- `maxDurationSeconds` starts at the first workflow execution and includes approval waits.
  It gates new calls, including retries, without interrupting in-flight requests or waking a suspended run.
  With neither limit set, existing histories keep their step numbering.

The output includes `stopReason`, `confirmedTokens`, `unknownUsageCalls`, `replayHits` and
`replayedTokensEstimate`. Replayed responses rebuild the logical budget without issuing a new request.
Avoid routing budgeted runs to older workers that do not know the new history markers.

Node-local fair semaphores limit concurrent model and tool calls independently.
Set `agent.llm.max-concurrent` (16) or `agent.tools.max-concurrent` (32) to tune capacity.
Both groups accept `acquire-timeout-ms` (10000). A permit timeout follows the activity retry policy.
These limits apply per application instance.
