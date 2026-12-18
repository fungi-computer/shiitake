import { expect, it, vi } from "vitest";
import { deliverCloudflareAlarms } from "../src/testing.js";
import { cloudflareStorageFixture } from "./fixtures/cloudflare-storage.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

it("tracks next-millisecond delivery through waitUntil without awaiting future work", async () => {
  vi.useFakeTimers();
  const clock = vi.spyOn(Date, "now").mockReturnValue(1_000);
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const tasks: Promise<unknown>[] = [];
  const alarm = vi.fn(() => Promise.resolve());
  const stop = deliverCloudflareAlarms(
    { storage, waitUntil: (task) => tasks.push(task) },
    alarm,
  );
  try {
    await Promise.all(tasks);
    tasks.length = 0;
    await storage.setAlarm(Date.now() + 1);
    expect(tasks).toHaveLength(1);
    expect(alarm).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    for (const task of tasks) await task;
    expect(alarm).toHaveBeenCalledOnce();
    tasks.length = 0;
    await storage.setAlarm(Date.now() + 60_000);
    expect(tasks).toHaveLength(0);
  } finally {
    stop();
    fixture.close();
    clock.mockRestore();
    vi.useRealTimers();
  }
});
