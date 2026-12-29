package org.opentmf.outbox.internal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.core.task.TaskRejectedException;

/**
 * The CONCURRENT lane (1.6.0): a HAND-OFF QUEUE in front of {@code max-in-flight} slots. The relay
 * claims rows AHEAD of the slots and hands them over in claim order; the permits bound the SENDS,
 * never the claim. Each permit is one worker - a thread that takes queued sends one after another
 * until the queue is empty, then returns its permit. Workers run on VIRTUAL threads when the
 * runtime is 21+ and the application enables {@code spring.threads.virtual.enabled}, on platform
 * threads otherwise (the library's bytecode stays on Java 17; Spring's executor reaches the virtual
 * threads at runtime). {@link SimpleAsyncTaskExecutor} starts one thread per worker and has no
 * bound of its own, so the permits are the thread bound as well.
 *
 * <p>HOW FAR AHEAD the relay claims follows the sends (1.9.0): the queue holds no more rows than
 * the slots start within {@link #HORIZON} - {@code live slots x 1 s / send time}, from a moving
 * average of the sends, and never more than {@code capacity} (the relay's {@code batch-size}). A
 * slot is LIVE unless its current send has run longer than the horizon: a slot busy with a slow
 * send starts nothing soon, whatever the average says - so a lane that mixes fast sends with slow
 * ones never queues a row behind its slow ones. Rows queued in the second before the slots turned
 * slow are GIVEN BACK ({@link #evictStranded}): once no slot is live, the relay releases their
 * leases and any pod with a free slot takes them. With
 * fast sends that is the 1.6.0 queue, and the claim's cost stays off the sends' path; with sends
 * slower than a second per slot it is NONE: the claim takes only the free slots, and no row waits
 * behind a busy slot while its lease runs out. A queued row thus waits about a second at most.
 * Until a send has been measured the lane claims nothing ahead. The relay claims only
 * while the queue is at most half that depth; crossing it on the way down nudges the relay, and so
 * does a worker running out of work. Up to 1.8.0 the depth was always the capacity: behind slow
 * sends a short-lease row waited in the queue, its lease lapsed, the next pass claimed it again and
 * queued it at the tail - for minutes.
 *
 * <p>A queued row's lease still runs while it waits: the send renews it first once it has waited
 * a tenth of it, and the relay never claims a row it still holds queued (see {@code
 * OutboxRelayWorker}).
 */
@Slf4j
class OutboxConcurrentLane {

  /** The moving average's weight of a new sample: 1/8. */
  private static final int SMOOTHING = 8;

  /** How long a queued row may wait for a slot, at most about: the queue's depth follows it. */
  static final Duration HORIZON = Duration.ofSeconds(1);

  private final Semaphore permits;
  private final int maxInFlight;
  private final int capacity;
  private final AtomicReference<SimpleAsyncTaskExecutor> executor;
  private final boolean virtual;
  private final Queue<Queued> queue = new ConcurrentLinkedQueue<>();

  /** A queued send and the row it sends ({@code -1}: no row, never given back). */
  private record Queued(long rowId, int rows, Runnable send) {}
  private final AtomicInteger queued = new AtomicInteger();
  private final AtomicReference<Runnable> onRoom = new AtomicReference<>(() -> {});
  /** Moving average of one send (renewal, send, booking), in nanoseconds; 0 = none measured yet. */
  private final AtomicLong sendNanos = new AtomicLong();

  /** When each worker's current send started ({@link System#nanoTime()}), by worker thread. */
  private final Map<Thread, Long> sendStarted = new ConcurrentHashMap<>();
  private volatile boolean closed;

  /** The lane's worker threads while they run - joined and interrupted by a stopping relay. */
  private final Set<Thread> workers = new HashSet<>();

  private final Duration shutdownGrace;

  OutboxConcurrentLane(int maxInFlight, int capacity, boolean virtual, Duration shutdownGrace) {
    this.permits = new Semaphore(maxInFlight);
    this.maxInFlight = maxInFlight;
    this.capacity = capacity;
    this.virtual = virtual;
    this.executor = new AtomicReference<>(newExecutor(virtual));
    this.shutdownGrace = shutdownGrace;
  }

  private static SimpleAsyncTaskExecutor newExecutor(boolean virtual) {
    SimpleAsyncTaskExecutor created = new SimpleAsyncTaskExecutor("opentmf-outbox-send-");
    created.setDaemon(true);
    created.setVirtualThreads(virtual);
    return created;
  }

  /**
   * Takes sends again, on new workers - a restarted relay's, once the previous run's workers have
   * ended (their slots are back and the stop emptied the queue).
   */
  void open() {
    executor.set(newExecutor(virtual));
    closed = false;
  }

  /** Whether the sends run on virtual threads. */
  boolean isVirtual() {
    return virtual;
  }

  /** Called when the queue drains to half its depth or a worker runs out of work. */
  void onRoom(Runnable callback) {
    onRoom.set(callback);
  }

  /** One send (its renewal, the send, its booking) took this long. */
  void sendTook(long nanos) {
    long sample = Math.max(1, nanos);
    sendNanos.updateAndGet(old -> old == 0 ? sample : old + (sample - old) / SMOOTHING);
  }

  /**
   * How many rows the queue holds ahead of the slots: as many as the LIVE slots start within the
   * {@link #HORIZON}, at most the capacity; none before a send has been measured, none while a
   * send takes longer than the horizon per slot, and none while every slot is busy with a send
   * older than the horizon - a queued row would only wait behind them.
   */
  int depth() {
    long send = sendNanos.get();
    if (send == 0) {
      return 0;
    }
    return (int) Math.min(capacity, liveSlots() * HORIZON.toNanos() / send);
  }

  /** The slots that are free, or busy with a send younger than the horizon. */
  int liveSlots() {
    long now = System.nanoTime();
    long slow = sendStarted.values().stream().filter(t -> now - t >= HORIZON.toNanos()).count();
    return (int) Math.max(0, maxInFlight - slow);
  }

  /**
   * How many rows the relay may claim now: none while the queue is more than half its depth, else
   * the free slots plus the depth, less what is queued - at most the capacity.
   */
  int room() {
    int waiting = queued.get();
    int depth = depth();
    if (waiting > depth / 2) {
      return 0;
    }
    return Math.max(0, Math.min(capacity, permits.availablePermits() + depth) - waiting);
  }

  /** Rows claimed and waiting for a slot. */
  int queued() {
    return queued.get();
  }

  /**
   * Slots with a send right now. Fewer than the permits taken: a worker started beside another may
   * find the queue empty and end, and it never had a send.
   */
  int busy() {
    return sendStarted.size();
  }

  /** How many slots there are. */
  int maxInFlight() {
    return maxInFlight;
  }

  /** Free slots right now. */
  int available() {
    return permits.availablePermits();
  }

  /**
   * Queues one claimed send behind those already waiting and starts a worker if a slot is free. A
   * closed lane refuses it; the row's lease then lapses and a relay takes it again.
   *
   * @return whether the send was queued
   */
  boolean submit(Runnable send) {
    return submit(-1, 1, send);
  }

  /** {@link #submit(Runnable)} for row {@code rowId} - which {@link #evictStranded} may give back. */
  boolean submit(long rowId, Runnable send) {
    return submit(rowId, 1, send);
  }

  /**
   * {@link #submit(long, Runnable)} for a unit of {@code rows} sends on one slot (1.12.0: a key's
   * run, {@code rowId} its head): it counts as that many rows in the queue's depth.
   */
  boolean submit(long rowId, int rows, Runnable send) {
    if (closed) {
      return false;
    }
    queued.addAndGet(rows); // first: a worker's poll never drives the count below zero
    queue.add(new Queued(rowId, rows, send));
    startWorkers();
    return true;
  }

  /**
   * The calling worker starts the next send of its unit (1.12.0, a key's run): the send before is
   * measured as a send of its own, and the slot counts as live again for the horizon.
   */
  void nextRow() {
    Thread worker = Thread.currentThread();
    long now = System.nanoTime();
    Long started = sendStarted.put(worker, now);
    if (started != null) {
      sendTook(now - started);
    }
  }

  /**
   * Takes the queued rows out of the queue - unsent - while NO slot is live: every slot is busy
   * with a send older than the {@link #HORIZON}, so a queued row would only wait behind them. They
   * were claimed in the second before the slots turned slow; the caller gives their leases back,
   * for any pod with a free slot. A send a worker took meanwhile stays taken.
   *
   * @return the rows taken out; none while a slot is live
   */
  List<Long> evictStranded() {
    if (queued.get() == 0 || liveSlots() > 0) {
      return List.of();
    }
    List<Long> evicted = new ArrayList<>();
    for (Queued entry : queue) {
      if (entry.rowId() >= 0 && queue.remove(entry)) {
        queued.addAndGet(-entry.rows());
        evicted.add(entry.rowId());
      }
    }
    return evicted;
  }

  /** One worker per free slot while sends wait. */
  private void startWorkers() {
    while (!closed && queued.get() > 0 && permits.tryAcquire()) {
      try {
        executor.get().execute(this::work);
      } catch (TaskRejectedException ex) {
        permits.release();
        log.debug("Outbox send worker not started - the concurrent lane is closing", ex);
        return;
      }
    }
  }

  /**
   * A worker: sends one queued row after another, then returns its slot. A send queued between its
   * last empty poll and the release found no free slot - so it looks once more, and starts the
   * worker that send needs.
   */
  @SuppressWarnings("java:S1181") // an Error is a failed attempt; nothing leaves the thread (F-4)
  private void work() {
    synchronized (workers) {
      workers.add(Thread.currentThread());
    }
    try {
      for (Queued next = poll(); next != null; next = poll()) {
        Runnable send = next.send();
        long begun = System.nanoTime();
        sendStarted.put(Thread.currentThread(), begun);
        Long last = null;
        try {
          send.run(); // the relay worker catches and logs; this guard is the last line
        } catch (Throwable ex) {
          log.error("Outbox send worker caught what a send threw - the worker goes on", ex);
        } finally {
          last = sendStarted.remove(Thread.currentThread()); // a run's last send started then
        }
        sendTook(System.nanoTime() - (last != null ? last : begun));
      }
    } finally {
      permits.release();
      startWorkers();
      onRoom.get().run();
      synchronized (workers) {
        workers.remove(Thread.currentThread());
        workers.notifyAll();
      }
    }
  }

  private Queued poll() {
    if (closed) {
      return null;
    }
    Queued next = queue.poll();
    if (next == null) {
      return null;
    }
    int half = depth() / 2;
    int after = queued.addAndGet(-next.rows());
    if (after <= half && after + next.rows() > half) {
      onRoom.get().run(); // half drained: time for the next claim
    }
    return next;
  }

  /**
   * Stops taking sends and waits up to the shutdown grace for those in flight to finish and book,
   * then interrupts them and waits as long again for them to end; queued rows are dropped unsent,
   * and they - like whatever was still running after the grace - are redelivered once their leases
   * lapse. The relay stops the lane in its steps instead ({@link #shutdown}, {@link #awaitUntil},
   * {@link #interrupt}), on its one deadline.
   */
  void close() {
    shutdown();
    awaitUntil(System.nanoTime() + shutdownGrace.toNanos());
    interrupt();
    awaitUntil(System.nanoTime() + shutdownGrace.toNanos());
  }

  /** Takes no send from now on and drops the queued ones; the sends in flight run on. */
  void shutdown() {
    closed = true;
    int dropped = 0;
    while (queue.poll() != null) {
      dropped++;
    }
    queued.set(0);
    if (dropped > 0) {
      log.info("Outbox relay stopping - {} queued rows not sent; their leases lapse", dropped);
    }
    executor.get().close(); // refuses new workers; it waits for nothing, the relay joins them
  }

  /** Waits until every worker has ended or the deadline passed; whether they all ended. */
  boolean awaitUntil(long deadline) {
    synchronized (workers) {
      for (long left = OutboxStops.left(deadline);
          !workers.isEmpty() && left > 0;
          left = OutboxStops.left(deadline)) {
        try {
          TimeUnit.NANOSECONDS.timedWait(workers, left);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          break;
        }
      }
      return workers.isEmpty();
    }
  }

  /** Interrupts the workers still running. */
  void interrupt() {
    synchronized (workers) {
      workers.forEach(Thread::interrupt);
    }
  }

  /** The workers still running, by name. */
  List<String> alive() {
    synchronized (workers) {
      return workers.stream().map(Thread::getName).sorted().toList();
    }
  }
}
