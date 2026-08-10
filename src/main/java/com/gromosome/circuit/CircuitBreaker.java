package com.gromosome.circuit;
import java.time.*;import java.util.concurrent.*;import java.util.concurrent.atomic.AtomicInteger;import java.util.function.Consumer;
public final class CircuitBreaker implements AutoCloseable{
 public enum State{CLOSED,OPEN,HALF_OPEN}
 @FunctionalInterface public interface CheckedOperation{void run()throws Exception;}
 public record Config(String id,String service,String target,int failureThreshold,int maxConcurrent,Duration openTimeout,Duration requestTimeout){}
 private final Config config;private final TelemetryReporter reporter;private final ExecutorService calls=Executors.newCachedThreadPool();private final ExecutorService fallbacks=Executors.newCachedThreadPool(r->{var t=new Thread(r,"gromo-fallback");t.setDaemon(true);return t;});private final AtomicInteger inFlight=new AtomicInteger();private int failures;private State state=State.CLOSED;private Instant openedAt;
 public CircuitBreaker(Config c,TelemetryReporter r){config=c;reporter=r;}
 public void execute(CheckedOperation op,Consumer<Throwable> fallback)throws Exception{
  synchronized(this){if(state==State.OPEN){if(Duration.between(openedAt,Instant.now()).compareTo(config.openTimeout())<0){var e=new CircuitOpenException();emit("rejected",e,0);runFallback(fallback,e);throw e;}state=State.HALF_OPEN;}if(inFlight.get()>=config.maxConcurrent()||(state==State.HALF_OPEN&&inFlight.get()>0)){var e=new CircuitBusyException();emit("busy",e,0);runFallback(fallback,e);throw e;}inFlight.incrementAndGet();}
  long start=System.nanoTime();try{var f=calls.submit(()->{try{op.run();}catch(Exception e){throw new CompletionException(e);}});f.get(config.requestTimeout().toMillis(),TimeUnit.MILLISECONDS);synchronized(this){state=State.CLOSED;failures=0;}emit("success",null,start);}catch(Exception raw){Throwable e=raw instanceof ExecutionException&&raw.getCause()!=null?raw.getCause():raw;synchronized(this){if(++failures>=config.failureThreshold()){state=State.OPEN;openedAt=Instant.now();}}emit("failure",e,start);runFallback(fallback,e);if(e instanceof Exception x)throw x;throw new RuntimeException(e);}finally{inFlight.decrementAndGet();}}
 private void runFallback(Consumer<Throwable> f,Throwable e){if(f!=null)fallbacks.execute(()->f.accept(e));}
 private void emit(String outcome,Throwable e,long start){if(reporter!=null)reporter.emit(TelemetryEvent.of(config,state,outcome,e,start==0?0:(System.nanoTime()-start)/1_000_000));}
 public synchronized State state(){return state;}public void close(){calls.shutdownNow();fallbacks.shutdown();if(reporter!=null)reporter.close();}
}
class CircuitOpenException extends RuntimeException{CircuitOpenException(){super("circuit is open");}}
class CircuitBusyException extends RuntimeException{CircuitBusyException(){super("circuit is busy");}}
