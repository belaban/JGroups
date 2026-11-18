package org.jgroups.protocols;

import org.jgroups.Global;
import org.jgroups.JChannel;
import org.jgroups.ObjectMessage;
import org.jgroups.util.MyReceiver;
import org.jgroups.util.Util;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

/**
 * Tests {@link BLOCK}
 * @author Bela Ban
 * @since  5.6.0
 */
@Test(groups=Global.FUNCTIONAL)
public class BLOCK_Test {
    protected JChannel            a;
    protected MyReceiver<Integer> r;
    protected BLOCK               block;

    @BeforeMethod protected void setup() throws Exception {
        a=new JChannel(Util.getTestStack(block=new BLOCK())).name("A").connect(BLOCK_Test.class.getSimpleName());
        a.setReceiver(r=new MyReceiver<>());
    }

    @AfterMethod protected void destroy() {
        Util.close(a);
    }

    public void testBlocking() throws TimeoutException {
        final int NUM=20;
        Thread[] senders=new Thread[NUM];
        for(int i=0; i < senders.length; i++) {
            final int j=i;
            senders[i]=new Thread(() -> {
                try {
                    a.send(new ObjectMessage(null, j));
                }
                catch(Exception e) {
                    throw new RuntimeException(e);
                }
            });
            senders[i].start();
        }
        Util.waitUntilTrue(500, 100, () -> Stream.of(senders).anyMatch(t -> !t.isAlive()));
        assert Stream.of(senders).allMatch(Thread::isAlive);

        System.out.printf("-- unblocking %d blocked threads:\n", senders.length);
        block.unblock();
        long start=System.nanoTime();
        Util.waitUntil(5000, 50, () -> Stream.of(senders).noneMatch(Thread::isAlive));
        Util.waitUntil(5000, 50, () -> r.size() == NUM, () -> String.format("expected %d but got %d", NUM, r.size()));
        Util.waitUntil(5000, 50, () -> block.blocked() == 0);
        long time=System.nanoTime()-start;
        System.out.printf("-- received %d messages in %s: %s\n", r.size(), Util.printTime(time), r.list());
    }
}
