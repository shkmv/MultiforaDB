// Keep the scale fixture's two raw sessions active through long data phases.
'use strict';
const { setTimeout: delay } = require('timers/promises');

class HistoryLease {
  constructor(cluster, fixture, timeout_ms, signal, abort, options = {}) {
    this.cluster = cluster;
    this.fixture = fixture;
    this.signal = signal;
    this.abort = abort;
    this.now = options.now || Date.now;
    this.interval_ms = options.interval_ms || Math.min(60000, timeout_ms / 4);
    if (!Number.isFinite(timeout_ms) || timeout_ms <= 0 ||
        this.interval_ms <= 0 || this.interval_ms >= timeout_ms / 2) {
      throw new Error('invalid session lease schedule');
    }
    this.budget_ms = timeout_ms / 2;
    this.stopper = new AbortController();
    this.record = { timeoutMs: timeout_ms, intervalMs: this.interval_ms,
      renewed: 0, errors: 0, startedAt: this.now(), lastSuccessAt: this.now(), maxGapMs: 0 };
  }

  check() {
    if (this.stopper.signal.aborted) return;
    const gap = Math.max(0, this.now() - this.record.lastSuccessAt);
    this.record.maxGapMs = Math.max(this.record.maxGapMs, gap);
    if (gap >= this.budget_ms) throw new Error('fixture session lease budget exceeded');
  }

  async renew() {
    this.signal.throwIfAborted();
    if (this.stopper.signal.aborted) return;
    this.check();
    const primary = await this.cluster.waitPrimary(2000);
    this.signal.throwIfAborted();
    const retry = await this.cluster.raw(primary, 'scale', this.fixture.retry);
    if (retry.value?.n !== 1) {
      const error = new Error('fixture retry was reexecuted instead of returned from history');
      this.abort(error);
      throw error;
    }
    this.signal.throwIfAborted();
    const commit = await this.cluster.raw(primary, 'admin', this.fixture.commit);
    if (commit.ok !== 1) throw new Error('fixture commit history missing');
    // Check the old deadline before accepting success: an excessive gap cannot
    // be hidden by resetting its timestamp with a late successful reply.
    this.check();
    this.record.renewed++;
    this.record.lastSuccessAt = this.now();
  }

  start() {
    const signal = AbortSignal.any([this.signal, this.stopper.signal]);
    this.work = (async () => {
      while (!signal.aborted) {
        try { await delay(this.interval_ms, undefined, { signal }); }
        catch (error) { if (signal.aborted) return; throw error; }
        try { await this.renew(); }
        catch (error) {
          if (signal.aborted) return;
          this.record.errors++;
          this.record.lastError = { at: this.now(), code: error.code, message: error.message };
          try { this.check(); } catch (expired) { this.abort(expired); return; }
        }
      }
    })();
    this.work.catch(this.abort);
  }

  async stop() {
    this.check();
    this.stopper.abort();
    if (this.work) await this.work;
    this.record.stoppedAt = this.now();
  }
}
module.exports = { HistoryLease };
