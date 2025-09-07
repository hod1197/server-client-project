package bgu.spl.net.srv;

import java.util.LinkedList;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ActorThreadPool {
   private final Map<Object, Queue<Runnable>> acts;
   private final ReadWriteLock actsRWLock;
   private final Set<Object> playingNow;
   private final ExecutorService threads;

   public ActorThreadPool(int threads) {
      this.threads = Executors.newFixedThreadPool(threads);
      this.acts = new WeakHashMap();
      this.playingNow = ConcurrentHashMap.newKeySet();
      this.actsRWLock = new ReentrantReadWriteLock();
   }

   public void submit(Object act, Runnable r) {
      synchronized(act) {
         if (!this.playingNow.contains(act)) {
            this.playingNow.add(act);
            this.execute(r, act);
         } else {
            this.pendingRunnablesOf(act).add(r);
         }

      }
   }

   public void shutdown() {
      this.threads.shutdownNow();
   }

   private Queue<Runnable> pendingRunnablesOf(Object act) {
      this.actsRWLock.readLock().lock();
      Queue<Runnable> pendingRunnables = (Queue)this.acts.get(act);
      this.actsRWLock.readLock().unlock();
      if (pendingRunnables == null) {
         this.actsRWLock.writeLock().lock();
         this.acts.put(act, pendingRunnables = new LinkedList());
         this.actsRWLock.writeLock().unlock();
      }

      return (Queue)pendingRunnables;
   }

   private void execute(Runnable r, Object act) {
      this.threads.execute(() -> {
         try {
            r.run();
         } finally {
            this.complete(act);
         }

      });
   }

   private void complete(Object act) {
      synchronized(act) {
         Queue<Runnable> pending = this.pendingRunnablesOf(act);
         if (pending.isEmpty()) {
            this.playingNow.remove(act);
         } else {
            this.execute((Runnable)pending.poll(), act);
         }

      }
   }
}
