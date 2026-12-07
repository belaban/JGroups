package org.jgroups.protocols;

import org.jgroups.Message;
import org.jgroups.annotations.MBean;
import org.jgroups.stack.Protocol;

import java.util.concurrent.CountDownLatch;

/**
 * Blocks outgoing messages until unblocked. Used by {@link org.jgroups.admin.SwitchAdminHandler}.
 * @author Bela Ban
 * @since  5.6.0
 */
@MBean(description="Blocks messages sent down the stack")
public class BLOCK extends Protocol {
    protected volatile CountDownLatch latch=new CountDownLatch(1);

    /** Unblocks potentially blocked senders */
    public BLOCK unblock() {
        final CountDownLatch l=latch;
        if(l != null)
            l.countDown();
        return this;
    }

    @Override
    public Object down(Message msg) {
        final CountDownLatch l=latch;
        try {
            if(l != null)
                l.await();
        }
        catch(InterruptedException e) {

        }
        return down_prot.down(msg);
    }

    @Override
    public void start() throws Exception {
        latch=new CountDownLatch(1);
    }

    @Override
    public void stop() {
        latch.countDown();
    }
}
