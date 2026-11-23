export interface TimerHandle {
  readonly id: number;
}

export interface Clock {
  now(): number;
  setTimeout(callback: () => void, delayMs: number): TimerHandle;
  clearTimeout(handle: TimerHandle | undefined): void;
}

export class SystemClock implements Clock {
  private sequence = 0;
  private readonly timers = new Map<number, ReturnType<typeof setTimeout>>();

  now(): number {
    return Date.now();
  }

  setTimeout(callback: () => void, delayMs: number): TimerHandle {
    const id = ++this.sequence;
    const timer = setTimeout(() => {
      this.timers.delete(id);
      callback();
    }, Math.max(0, delayMs));
    this.timers.set(id, timer);
    return { id };
  }

  clearTimeout(handle: TimerHandle | undefined): void {
    if (!handle) return;
    const timer = this.timers.get(handle.id);
    if (timer !== undefined) {
      clearTimeout(timer);
      this.timers.delete(handle.id);
    }
  }
}

interface ManualTimer {
  id: number;
  at: number;
  callback: () => void;
  cancelled: boolean;
}

export class ManualClock implements Clock {
  private current = 0;
  private sequence = 0;
  private timers: ManualTimer[] = [];

  now(): number {
    return this.current;
  }

  setTimeout(callback: () => void, delayMs: number): TimerHandle {
    const timer: ManualTimer = {
      id: ++this.sequence,
      at: this.current + Math.max(0, delayMs),
      callback,
      cancelled: false
    };
    this.timers.push(timer);
    return { id: timer.id };
  }

  clearTimeout(handle: TimerHandle | undefined): void {
    if (!handle) return;
    const timer = this.timers.find((candidate) => candidate.id === handle.id);
    if (timer) timer.cancelled = true;
  }

  advance(ms: number): void {
    this.current += ms;
    for (;;) {
      const due = this.timers
        .filter((timer) => !timer.cancelled && timer.at <= this.current)
        .sort((a, b) => a.at - b.at || a.id - b.id)[0];
      if (!due) break;
      due.cancelled = true;
      this.timers = this.timers.filter((timer) => timer !== due);
      due.callback();
    }
  }
}
