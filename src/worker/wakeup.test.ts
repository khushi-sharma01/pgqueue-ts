import { it } from 'vitest';
import { Wakeup } from './wakeup.js';
it('wakes all waiters and avoids missed wakeups between claim and sleep', async () => {
  const wakeup = new Wakeup('', []);
  const v = wakeup.version();
  const all = [wakeup.wait(v, 10000), wakeup.wait(v, 10000)];
  wakeup.signal();
  await Promise.all(all);
  await wakeup.wait(v, 10000);
  const waiting = wakeup.wait(wakeup.version(), 10000);
  await wakeup.close();
  await waiting;
});
