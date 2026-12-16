package org.jgroups.protocols;

import org.jgroups.Global;
import org.jgroups.JChannel;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.STABLE;
import org.jgroups.stack.Protocol;
import org.jgroups.util.Util;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * Tests {@link ASYM_ENCRYPT} with {@link KEM_KEY_EXCHANGE}. Skipped on JDKs which don't support ML-KEM (JDK &lt; 24)
 * @author Bela Ban
 * @since  5.6.0
 */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true)
public class KEM_KEY_EXCHANGE_Test extends EncryptTest {

    @BeforeMethod protected void init() throws Exception {
        try {
            KeyPairGenerator.getInstance("ML-KEM-768");
            Class.forName("javax.crypto.KEM");
        }
        catch(Exception ex) {
            throw new SkipException("ML-KEM is not supported by this JDK (requires JDK 24+)");
        }
        super.init();
    }

    @AfterMethod protected void destroy() {
        super.destroy();
    }

    /** All members must have fetched the same group key from the key server via KEM */
    public void testSameGroupKey() throws Exception {
        Util.waitUntilAllChannelsHaveSameView(10000, 500, a, b, c);
        byte[] version_a=version(a);
        assert Arrays.equals(version_a, version(b)) : "A and B have different secret key versions";
        assert Arrays.equals(version_a, version(c)) : "A and C have different secret key versions";
    }

    /** Joiners that fetch the key are able to exchange messages */
    public void testMessageExchange() throws Exception {
        a.send(null, "from A");
        b.send(null, "from B");
        c.send(null, "from C");
        Util.waitUntil(5000, 200, () -> Stream.of(ra,rb,rc).allMatch(r -> r.size() == 3));
    }

    /** The default KEM algorithm is ML-KEM-768 */
    public void testKemAlgorithm() throws Exception {
        KEM_KEY_EXCHANGE ke=a.getProtocolStack().findProtocol(KEM_KEY_EXCHANGE.class);
        assert ke != null;
        assert "ML-KEM-768".equals(ke.getKemAlgorithm());
    }

    @Override protected JChannel create(String name, Consumer<List<Protocol>> c) throws Exception {
        List<Protocol> protocols=new ArrayList<>(Arrays.asList(
          new SHARED_LOOPBACK(),
          new SHARED_LOOPBACK_PING(),
          new KEM_KEY_EXCHANGE(),
          new ASYM_ENCRYPT().setUseExternalKeyExchange(true)
            .symKeylength(128).symAlgorithm(symAlgorithm()).symIvLength(symIvLength()).asymKeylength(512).asymAlgorithm("RSA"),
          new NAKACK2().useMcastXmit(false),
          new UNICAST3(),
          new STABLE(),
          new GMS().setJoinTimeout(2000)));
        if(c != null)
            c.accept(protocols);
        return new JChannel(protocols).name(name);
    }

    protected static byte[] version(JChannel ch) {
        ASYM_ENCRYPT asym=ch.getProtocolStack().findProtocol(ASYM_ENCRYPT.class);
        return asym.symVersion();
    }
}
