package org.jgroups.util;

import org.jgroups.Address;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Similar to {@link ResponseCollector}, but asynchronous. This means we don't usually block-wait for all results, but
 * pass a lambda to be invoked when all results have been received.
 * @param <T> T
 * @author Bela Ban
 * @since 5.6.0
 */
public class AsyncResponseCollector<T> extends ResponseCollector<T> {
    protected Consumer<Map<Address,?super T>> consumer;
    protected boolean                         complete;


    public AsyncResponseCollector() {
        super();
    }

    /**
     * @param members List of members from which we expect responses
     */
    public AsyncResponseCollector(Collection<Address> members) {
        super(members);
    }

    public AsyncResponseCollector(Address ... members) {
        super(members);
    }

    public AsyncResponseCollector<T> thenAccept(Consumer<Map<Address,? super T>> c) {
        this.consumer=c;
        return this;
    }

    public boolean complete() {return complete;}

    public boolean add(Address member, T data) {
        if(member == null)
            return false;
        boolean completed=false;
        lock.lock();
        try {
            if(!responses.containsKey(member))
                return false;
            responses.put(member, data);
            completed=completed();
            cond.signal(true);
        }
        finally {
            lock.unlock();
        }
        if(completed && consumer != null)
            consumer.accept(responses);
        return true;
    }

    public void remove(Address member) {
        if(member == null)
            return;
        boolean completed=false;
        lock.lock();
        try {
            if(responses.containsKey(member)) {
                responses.remove(member);
                cond.signal(true);
                completed=completed();
            }
        }
        finally {
            lock.unlock();
        }
        if(completed && consumer != null)
            consumer.accept(responses);
    }

    public void remove(List<Address> members) {
        if(members == null || members.isEmpty())
            return;
        boolean completed=false;
        lock.lock();
        try {
            members.forEach(responses::remove);
            cond.signal(true);
            completed=completed();
        }
        finally {
            lock.unlock();
        }
        if(completed && consumer != null)
            consumer.accept(responses);
    }

    public boolean retainAll(List<Address> members) {
        if(members == null || members.isEmpty())
            return false;
        boolean completed=false;
        lock.lock();
        try {
            if(responses.keySet().retainAll(members)) {
                cond.signal(true);
                completed=completed();
                return true;
            }
            return false;
        }
        finally {
            lock.unlock();
            if(completed && consumer != null)
                consumer.accept(responses);
        }
    }

    public void reset(Collection<Address> members) {
        super.reset(members);
        complete=false;
    }

    public void reset(Address ... members) {
        super.reset(members);
        complete=false;
    }

    protected boolean completed() {
        if(complete)
            return false;
        if(hasAllResponses())
            return complete=true;
        return false;
    }

}
