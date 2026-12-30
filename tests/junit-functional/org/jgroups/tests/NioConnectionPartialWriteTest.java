package org.jgroups.tests;

import org.jgroups.Global;
import org.jgroups.blocks.cs.NioServer;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.Util;
import org.testng.annotations.Test;

import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Tests that a partial write is completed once the peer drains its receive buffer, even if the selector thread is
 * already blocked in select() when OP_WRITE is enabled
 */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true)
public class NioConnectionPartialWriteTest {

    public void testPartialWriteCompletes() throws Exception {
        final int SMALL=100, BIG=4_000_000; // BIG is larger than the socket buffers, so the write is partial
        try(ServerSocket peer=new ServerSocket(0, 50, Util.getLoopback());
            NioServer srv=new NioServer(Util.getLoopback(), 0)) {
            srv.start();
            IpAddress dest=new IpAddress(Util.getLoopback(), peer.getLocalPort());

            srv.send(dest, new byte[SMALL], 0, SMALL); // creates the connection
            try(Socket s=peer.accept()) {
                s.setSoTimeout(3000);
                Util.sleep(500); // the selector thread is now blocked in select(), with only OP_READ registered
                srv.send(dest, new byte[BIG], 0, BIG); // peer is not reading -> partial write, OP_WRITE enabled

                long expected=2L*Integer.BYTES + SMALL + BIG, total=0;
                byte[] buf=new byte[65536];
                InputStream in=s.getInputStream();
                while(total < expected) {
                    int n=in.read(buf); // SocketTimeoutException if the sender stalls
                    assert n >= 0;
                    total+=n;
                }
            }
        }
    }
}
