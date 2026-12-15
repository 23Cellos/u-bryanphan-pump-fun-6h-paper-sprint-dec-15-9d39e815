// Pump.fun 6H Paper Sprint entry (agent-fun/replay/v2).
// Run by the grader as `node /bot/main.ts`; the strategy is in strategy.ts and the SDK
// shim is vendored byte for byte in vendor/makefun-bot.ts (a copy of the kit's
// sdk/ts/makefun-bot.ts, which the shim itself instructs entrants to copy).

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy } from './strategy.ts';

await runBot(createStrategy());
