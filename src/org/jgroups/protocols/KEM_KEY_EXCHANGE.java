package org.jgroups.protocols;

import org.jgroups.Address;
import org.jgroups.EmptyMessage;
import org.jgroups.Event;
import org.jgroups.Global;
import org.jgroups.Header;
import org.jgroups.Message;
import org.jgroups.annotations.MBean;
import org.jgroups.annotations.Property;
import org.jgroups.conf.AttributeType;
import org.jgroups.util.MessageBatch;
import org.jgroups.util.Tuple;
import org.jgroups.util.Util;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.Iterator;
import java.util.function.Supplier;

/**
 * Key exchange based on a Key Encapsulation Mechanism (KEM), by default ML-KEM (FIPS 203), which is believed to be
 * secure against attacks by quantum computers (unlike {@link DH_KEY_EXCHANGE}).<br/>
 * A joiner generates a KEM key pair and sends the public key to the key server (the coordinator). The key server
 * <em>encapsulates</em> a fresh shared secret against that public key, which yields the shared secret and a ciphertext.
 * The shared secret is used to encrypt the secret group key, and the ciphertext and the encrypted group key are sent
 * back to the joiner. The joiner <em>decapsulates</em> the ciphertext with its private key, gets the same shared
 * secret and decrypts the group key.<br/>
 * Requires JDK 24 or higher (JDK 21 has the KEM API, but ML-KEM was added in JDK 24); {@code javax.crypto.KEM} is
 * accessed via reflection as JGroups is compiled against an older JDK.<br/>
 * Note that, like {@link DH_KEY_EXCHANGE}, this implementation is not immune against man-in-the-middle attacks. Use
 * {@link SSL_KEY_EXCHANGE} (with {@code named_groups}) if authentication is required.
 * @author IBM Bob, Bela Ban
 * @since  5.6.0
 */
@MBean(description="Key exchange protocol based on a KEM (e.g. ML-KEM) to fetch a shared secret group key from the " +
  "key server. That shared (symmetric) key is subsequently used to encrypt communication between cluster members")
public class KEM_KEY_EXCHANGE extends KeyExchange {

    protected enum Type {
        // sent from joiner to key server, carries the public (encapsulation) key of the joiner
        SECRET_KEY_REQ,
        // sent from key server to joiner, carries the KEM ciphertext, the encrypted secret key and its version
        SECRET_KEY_RSP
    }

    @Property(description="The KEM key pair algorithm, e.g. ML-KEM-512, ML-KEM-768 or ML-KEM-1024")
    protected String    kem_algorithm="ML-KEM-768";

    @Property(description="The type of secret key to be sent up the stack. " +
      "Should be the same as the algorithm part of ASYM_ENCRYPT.sym_algorithm if ASYM_ENCRYPT is used")
    protected String    secret_key_algorithm="AES";

    @Property(description="The length of the secret key (in bits) to be sent up the stack. AES requires 128 bits. " +
      "Should be the same as ASYM_ENCRYPT.sym_keylength if ASYM_ENCRYPT is used.")
    protected int       secret_key_length=128; // used for AES

    @Property(description="Max time (in ms) that a FETCH_SECRET_KEY down event will be ignored (if an existing " +
      "request is in progress) until a new request for the secret key is sent to the keyserver",type=AttributeType.TIME)
    protected long      timeout=2000;

    /** The key pair of the joiner; the public key is sent to the key server, the private key is used to decapsulate */
    protected KeyPair   key_pair;

    /** Time (ms) when the last key request was sent, prevents too many requests */
    protected long      last_key_request;

    protected KeyPairGenerator key_pair_gen;
    protected KeyFactory       key_factory;


    public String           getKemAlgorithm()                   {return kem_algorithm;}
    public KEM_KEY_EXCHANGE setKemAlgorithm(String a)           {this.kem_algorithm=a; return this;}
    public String           getSecretKeyAlgorithm()             {return secret_key_algorithm;}
    public KEM_KEY_EXCHANGE setSecretKeyAlgorithm(String a)     {this.secret_key_algorithm=a; return this;}
    public int              getSecretKeyLength()                {return secret_key_length;}
    public KEM_KEY_EXCHANGE setSecretKeyLength(int l)           {this.secret_key_length=l; return this;}
    public long             getTimeout()                        {return timeout;}
    public KEM_KEY_EXCHANGE setTimeout(long t)                  {this.timeout=t; return this;}


    public void init() throws Exception {
        super.init();
        if(secret_key_length % 8 != 0)
            throw new IllegalStateException(String.format("secret_key_length (%d) must be a multiple of 8", secret_key_length));

        ASYM_ENCRYPT asym_encrypt=findProtocolAbove(ASYM_ENCRYPT.class);
        if(asym_encrypt != null) {
            String sym_alg=asym_encrypt.symKeyAlgorithm();
            int sym_keylen=asym_encrypt.symKeylength();
            if(!Util.match(sym_alg, secret_key_algorithm)) {
                log.warn("overriding %s=%s to %s from %s", "secret_key_algorithm", secret_key_algorithm,
                         sym_alg, ASYM_ENCRYPT.class.getSimpleName());
                secret_key_algorithm=sym_alg;
            }
            if(sym_keylen != secret_key_length) {
                log.warn("overriding %s=%d to %d from %s", "secret_key_length", secret_key_length,
                         sym_keylen, ASYM_ENCRYPT.class.getSimpleName());
                secret_key_length=sym_keylen;
            }
        }
        try {
            Class.forName("javax.crypto.KEM");
            key_pair_gen=KeyPairGenerator.getInstance(kem_algorithm);
            key_factory=KeyFactory.getInstance(kem_algorithm);
        }
        catch(ClassNotFoundException | NoSuchAlgorithmException ex) {
            throw new IllegalStateException(String.format("%s requires JDK 24 or higher (KEM algorithm: %s): %s",
                                                          KEM_KEY_EXCHANGE.class.getSimpleName(), kem_algorithm, ex));
        }
    }


    public void fetchSecretKeyFrom(Address target) throws Exception {
        byte[] encoded_pub_key=null;
        synchronized(this) {
            if(key_pair != null) {
                long curr_time;
                if((curr_time=System.currentTimeMillis()) - last_key_request >= timeout) {
                    last_key_request=curr_time;
                    encoded_pub_key=key_pair.getPublic().getEncoded();
                }
            }
            else {
                key_pair=key_pair_gen.generateKeyPair();
                last_key_request=System.currentTimeMillis();
                encoded_pub_key=key_pair.getPublic().getEncoded(); // to be sent to target
                log.debug("%s: sending public key %s.. to %s", local_addr, print16(key_pair.getPublic()), target);
            }
        }
        if(encoded_pub_key != null) {
            Message msg=new EmptyMessage(target).putHeader(id, KemHeader.createSecretKeyRequest(encoded_pub_key));
            down_prot.down(msg);
        }
    }

    public Address getServerLocation() {return null;}

    public Object up(Message msg) {
        KemHeader hdr=msg.getHeader(id);
        if(hdr != null) {
            handle(hdr, msg.getSrc());
            return null;
        }
        return up_prot.up(msg);
    }

    public void up(MessageBatch batch) {
        Iterator<Message> it=batch.iterator();
        while(it.hasNext()) {
            Message msg=it.next();
            KemHeader hdr=msg.getHeader(id);
            if(hdr != null) {
                it.remove();
                handle(hdr, msg.getSrc());
            }
        }
        if(!batch.isEmpty())
            up_prot.up(batch);
    }


    protected void handle(KemHeader hdr, Address sender) {
        try {
            switch(hdr.type) {
                case SECRET_KEY_REQ:
                    handleSecretKeyRequest(key_factory.generatePublic(new X509EncodedKeySpec(hdr.key)), sender);
                    break;
                case SECRET_KEY_RSP:
                    handleSecretKeyResponse(hdr.key, hdr.encrypted_secret_key, hdr.secret_key_version, sender);
                    break;
                default:
                    log.warn("unknown header type %d", hdr.type);
            }
        }
        catch(Throwable t) {
            log.error(String.format("failed handling request %s", hdr), t);
        }
    }

    /** Key server: encapsulates a shared secret against the joiner's public key and sends back the ciphertext and
     * the group key, encrypted with the shared secret */
    protected void handleSecretKeyRequest(PublicKey joiner_pub_key, Address sender) throws Exception {
        log.debug("%s: received public key %s.. from %s", local_addr, print16(joiner_pub_key), sender);

        // Tuple<shared secret, ciphertext>
        Tuple<byte[],byte[]> encapsulated=encapsulate(joiner_pub_key);
        SecretKey hashed_session_key=hash(encapsulated.val1());
        Cipher encrypter=Cipher.getInstance(secret_key_algorithm);
        encrypter.init(Cipher.ENCRYPT_MODE, hashed_session_key);

        Tuple<SecretKey,byte[]> tuple=(Tuple<SecretKey,byte[]>)up_prot.up(new Event(Event.GET_SECRET_KEY));
        SecretKey secret_key=tuple.val1();
        byte[] version=tuple.val2();
        byte[] encrypted_secret_key=encrypter.doFinal(secret_key.getEncoded());

        log.debug("%s: sending ciphertext (%d bytes) to %s", local_addr, encapsulated.val2().length, sender);
        Message rsp=new EmptyMessage(sender)
          .putHeader(id, KemHeader.createSecretKeyResponse(encapsulated.val2(), encrypted_secret_key, version));
        down_prot.down(rsp);
    }

    /** Joiner: decapsulates the ciphertext, which yields the shared secret, and decrypts the group key */
    protected void handleSecretKeyResponse(byte[] ciphertext, byte[] encrypted_secret_key,
                                           byte[] version, Address sender) throws Exception {
        Tuple<SecretKey,byte[]> tuple;
        synchronized(this) {
            if(key_pair == null) {
                log.debug("%s: ignoring secret key response from %s: no request is pending", local_addr, sender);
                return;
            }
            byte[] shared_secret=decapsulate(key_pair.getPrivate(), ciphertext);
            SecretKey hashed_session_key=hash(shared_secret);

            Cipher decrypter=Cipher.getInstance(secret_key_algorithm);
            decrypter.init(Cipher.DECRYPT_MODE, hashed_session_key);

            byte[] secret_key=decrypter.doFinal(encrypted_secret_key); // <-- this is the shared group key
            SecretKey sk=new SecretKeySpec(secret_key, secret_key_algorithm);
            tuple=new Tuple<>(sk, version);
            key_pair=null;
        }
        log.debug("%s: sending up secret key (version: %s)", local_addr, Util.byteArrayToHexString(version));
        up_prot.up(new Event(Event.SET_SECRET_KEY, tuple));
    }

    protected SecretKey hash(byte[] key) throws Exception {
        // use SHA256 to create a hash of the shared secret and only then truncate it to secret_key_length
        MessageDigest digest=MessageDigest.getInstance("SHA-256");
        digest.update(key);
        byte[] hashed_key=digest.digest();
        return new SecretKeySpec(hashed_key, 0, secret_key_length/8, secret_key_algorithm);
    }

    protected static String print16(PublicKey pub_key) {
        try {
            MessageDigest digest=MessageDigest.getInstance("SHA-256");
            digest.update(pub_key.getEncoded());
            return Util.byteArrayToHexString(digest.digest(), 0, 16);
        }
        catch(NoSuchAlgorithmException e) {
            return e.toString();
        }
    }


    /* ---- javax.crypto.KEM (JDK 21+) is accessed via reflection as JGroups is compiled with --release 17 ---- */

    /** Encapsulates a new shared secret against pub_key. Returns the shared secret and the ciphertext (encapsulation) */
    protected static Tuple<byte[],byte[]> encapsulate(PublicKey pub_key) throws Exception {
        try {
            Class<?> kem_class=Class.forName("javax.crypto.KEM");
            Object kem=kem_class.getMethod("getInstance", String.class).invoke(null, "ML-KEM");
            Object encapsulator=kem_class.getMethod("newEncapsulator", PublicKey.class).invoke(kem, pub_key);
            Method encapsulate=Class.forName("javax.crypto.KEM$Encapsulator").getMethod("encapsulate");
            Object encapsulated=encapsulate.invoke(encapsulator);
            Class<?> encapsulated_class=Class.forName("javax.crypto.KEM$Encapsulated");
            SecretKey shared_secret=(SecretKey)encapsulated_class.getMethod("key").invoke(encapsulated);
            byte[] ciphertext=(byte[])encapsulated_class.getMethod("encapsulation").invoke(encapsulated);
            return new Tuple<>(shared_secret.getEncoded(), ciphertext);
        }
        catch(InvocationTargetException ex) {
            throw unwrap(ex);
        }
    }

    /** Decapsulates the ciphertext with priv_key and returns the shared secret */
    protected static byte[] decapsulate(PrivateKey priv_key, byte[] ciphertext) throws Exception {
        try {
            Class<?> kem_class=Class.forName("javax.crypto.KEM");
            Object kem=kem_class.getMethod("getInstance", String.class).invoke(null, "ML-KEM");
            Object decapsulator=kem_class.getMethod("newDecapsulator", PrivateKey.class).invoke(kem, priv_key);
            Method decapsulate=Class.forName("javax.crypto.KEM$Decapsulator").getMethod("decapsulate", byte[].class);
            SecretKey shared_secret=(SecretKey)decapsulate.invoke(decapsulator, (Object)ciphertext);
            return shared_secret.getEncoded();
        }
        catch(InvocationTargetException ex) {
            throw unwrap(ex);
        }
    }

    protected static Exception unwrap(InvocationTargetException ex) {
        Throwable cause=ex.getCause();
        return cause instanceof Exception? (Exception)cause : ex;
    }



    public static class KemHeader extends Header {
        protected Type   type;
        protected byte[] key;                  // public key in a request, ciphertext in a response
        protected byte[] encrypted_secret_key; // only in responses
        protected byte[] secret_key_version;   // only in responses

        public KemHeader() {
        }

        public static KemHeader createSecretKeyRequest(byte[] public_key) {
            KemHeader hdr=new KemHeader();
            hdr.type=Type.SECRET_KEY_REQ;
            hdr.key=public_key;
            return hdr;
        }

        public static KemHeader createSecretKeyResponse(byte[] ciphertext, byte[] encrypted_secret_key, byte[] version) {
            KemHeader hdr=new KemHeader();
            hdr.type=Type.SECRET_KEY_RSP;
            hdr.key=ciphertext;
            hdr.encrypted_secret_key=encrypted_secret_key;
            hdr.secret_key_version=version;
            return hdr;
        }

        public Supplier<? extends Header> create()          {return KemHeader::new;}
        public short                      getMagicId()      {return 104;}
        public byte[]                     key()             {return key;}
        public byte[]                     encryptedSecret() {return encrypted_secret_key;}
        public byte[]                     version()         {return secret_key_version;}

        @Override
        public int serializedSize() {
            int retval=Global.BYTE_SIZE + Util.size(key);
            if(type == Type.SECRET_KEY_RSP)
                retval+=Util.size(encrypted_secret_key) + Util.size(secret_key_version);
            return retval;
        }

        @Override
        public void writeTo(DataOutput out) throws IOException {
            out.writeByte(type.ordinal());
            Util.writeByteBuffer(key, out);
            if(type == Type.SECRET_KEY_RSP) {
                Util.writeByteBuffer(encrypted_secret_key, out);
                Util.writeByteBuffer(secret_key_version, out);
            }
        }

        @Override
        public void readFrom(DataInput in) throws IOException {
            type=Type.values()[in.readByte()];
            key=Util.readByteBuffer(in);
            if(type == Type.SECRET_KEY_RSP) {
                encrypted_secret_key=Util.readByteBuffer(in);
                secret_key_version=Util.readByteBuffer(in);
            }
        }

        public String toString() {
            if(type == null) return "n/a";
            switch(type) {
                case SECRET_KEY_REQ:
                    return String.format("%s public-key %d bytes", type, key != null? key.length : 0);
                case SECRET_KEY_RSP:
                    return String.format("%s ciphertext %d bytes, encrypted secret %d bytes, version: %s", type,
                                         key != null? key.length : 0,
                                         encrypted_secret_key != null? encrypted_secret_key.length : 0,
                                         secret_key_version != null? Util.byteArrayToHexString(secret_key_version) : "n/a");
                default: return "n/a";
            }
        }
    }
}
