package org.jgroups.protocols.relay;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.Message;
import org.jgroups.View;
import org.jgroups.util.Util;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Regression test for https://github.com/belaban/JGroups/issues/1084: TOPO_RSP messages created by
 * {@link RELAY3#sendResponseTo(Address, boolean)} and {@link RELAY3#sendResponsesForAllSites(Address)}
 * must bypass flow control (NO_FC) and must not block on a full bundler queue (DONT_BLOCK), because
 * they are sent synchronously from handleView() on the GMS view-installation thread. Without NO_FC,
 * a bridge UFC with exhausted credits blocks view installation indefinitely.
 * @author wangentong
 */
@Test(groups=Global.FUNCTIONAL)
public class RELAY3TopoResponseTest {

    protected static class CapturingRelay extends RELAY3 {
        protected final List<Message> sent=new ArrayList<>();
        @Override public Object down(Message msg) {
            sent.add(msg);
            return null;
        }
    }

    public void testTopoResponseBypassesFlowControl() {
        CapturingRelay relay=new CapturingRelay();
        Address a=Util.createRandomAddress("A"), b=Util.createRandomAddress("B");
        relay.setAddress(a);
        relay.site="lon";
        relay.view=View.create(a, 1, a, b);
        relay.topo.put("lon", relay.view);
        relay.topo.put("nyc", View.create(b, 1, b));

        relay.sendResponseTo(new SiteMaster(null), false);
        assert relay.sent.size() == 1;
        assertTopoResponseFlags(relay.sent.get(0));

        relay.sent.clear();
        relay.sendResponseTo(new SiteMaster(null), true); // all sites
        assert relay.sent.size() == 2: "expected one TOPO_RSP per cached site, got " + relay.sent.size();
        relay.sent.forEach(RELAY3TopoResponseTest::assertTopoResponseFlags);
    }

    protected static void assertTopoResponseFlags(Message msg) {
        assert msg.isFlagSet(Message.Flag.NO_FC):
          "TOPO_RSP must set NO_FC so bridge flow control cannot block GMS view installation";
        assert msg.isFlagSet(Message.TransientFlag.DONT_BLOCK):
          "TOPO_RSP must set DONT_BLOCK so a full bundler queue cannot block GMS view installation";
        assert msg.isFlagSet(Message.TransientFlag.DONT_LOOPBACK);
    }
}
