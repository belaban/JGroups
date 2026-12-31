package org.jgroups.protocols;

import org.jgroups.Message;
import org.jgroups.admin.Admin;
import org.jgroups.annotations.MBean;
import org.jgroups.annotations.ManagedAttribute;
import org.jgroups.annotations.ManagedOperation;
import org.jgroups.stack.Protocol;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Blocks outgoing messages until unblocked. Used by {@link org.jgroups.admin.SwitchAdminHandler}.
 * @author Bela Ban
 * @since  5.6.0
 */
@MBean(description="Blocks messages sent down the stack")
public class BLOCK extends Protocol {
    protected final CountDownLatch latch=new CountDownLatch(1);
    protected final AtomicInteger  blocked=new AtomicInteger();

    @ManagedAttribute(description="Status")
    public boolean blocking() {
        return latch.getCount() > 0;
    }

    @ManagedAttribute(description="Number of blocked threads")
    public int blocked() {return blocked.get();}

    @ManagedOperation(description="Unblocks potentially blocked senders")
    public BLOCK unblock() {
        latch.countDown();
        return this;
    }

    @Override
    public Object down(Message msg) {
        // the following messages are allowed to pass:
        // 1. admin messages
        // 2. OOB messages (we only drain regular messages
        // 3. messages with flag DONT_BLOCK set
        if(msg.isFlagSet(Message.Flag.OOB) || msg.isFlagSet(Message.TransientFlag.DONT_BLOCK) || msg.getHeader(Admin.ID) != null)
            return down_prot.down(msg);
        try {
            blockOnLatch();
            return down_prot.down(msg);
        }
        finally {
            blocked.decrementAndGet();
        }
    }

    @Override
    public void stop() {
        latch.countDown();
    }

    @Override
    public String toString() {
        return String.format("%s blocking: %b blocked threads: %,d", BLOCK.class.getSimpleName(), latch.getCount() > 0, blocked.get());
    }

    protected void blockOnLatch() {
        blocked.incrementAndGet();
        try {
            latch.await();
        }
        catch(InterruptedException e) {
            ;
        }
    }
}
