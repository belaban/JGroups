package org.jgroups.admin;

import org.jgroups.*;
import org.jgroups.protocols.BLOCK;
import org.jgroups.protocols.FORK;
import org.jgroups.protocols.TP;
import org.jgroups.protocols.VERSION;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.stack.AddressGenerator;
import org.jgroups.stack.Protocol;
import org.jgroups.stack.ProtocolStack;
import org.jgroups.util.*;

import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.jgroups.Message.Flag.OOB;

/**
 * Manages the switch from one protocol configuration to another one (same JGroups version).
 * Details in https://redhat.atlassian.net/browse/JGRP-3043
 * @author Bela Ban
 * @since  5.6.0
 */
public class SwitchAdminHandler extends AdminHandler {
    public static final String     KEY="switch";
    public static final String     INSERT_VERSION="insert-version"; //  | version |
    public static final String     ROLLBACK_INSERT_VERSION="rollback-insert-version";
    public static final String     INSERT_BLOCK="insert-block";
    public static final String     UNBLOCK="unblock";
    public static final String     ROLLBACK_INSERT_BLOCK="rollback-insert-block";

    public static final String     CREATE_NEW_STACK="create-new-stack"; // | <config (String)> |
    public static final String     ROLLBACK_NEW_STACK="rollback-new-stack";
    public static final String     DESTROY_OLD_STACK="destroy-old-stack";

    public static final String     PREPARE_CONNECT="prepare-connect"; // | expected cluster size |
    public static final String     ROLLBACK_CONNECT="rollback-connect";
    public static final String     SET_RECEIVER="set-receiver";
    public static final String     ROLLBACK_RECEIVER="rollback-receiver";
    // restores original receiver/up_handler
    public static final String     RESTORE_ORIGINAL_RECEIVER="restore-original-receiver";
    public static final String     SWITCH_TO_NEW_STACK="switch-to-new-stack";
    protected SwitchListener       listener;
    protected long                 timeout=10000; // ms
    protected boolean              verbose;
    protected List<Phase>          phases=new ArrayList<>(), completed_phases=new ArrayList<>();
    // used to create the new stack - deleted after successful switch ch/new_stack and tmp_channel/old_stack
    protected JChannel             tmp_channel;
    protected ProtocolStack        old_stack;
    protected Receiver             orig_receiver;
    protected UpHandler            orig_up_handler;
    protected boolean              drain_unicasts=true, drain_multicasts=true;

    protected static final Method  VIEW_ACCEPTED, UP_EVT;

    static {
        try {
            VIEW_ACCEPTED=Receiver.class.getMethod("viewAccepted", View.class);
            UP_EVT=UpHandler.class.getMethod("up", Event.class);
        }
        catch(NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }


    public SwitchAdminHandler(JChannel ch) {
        super(ch);
    }

    public SwitchAdminHandler listener(SwitchListener l)    {this.listener=l; return this;}
    public long               timeout()                     {return timeout;}
    public SwitchAdminHandler timeout(long t)               {this.timeout=t; return this;}
    public boolean            verbose()                     {return verbose;}
    public SwitchAdminHandler verbose(boolean verbose)      {this.verbose=verbose; return this;}
    public boolean            drainUnicasts()               {return drain_unicasts;}
    public void               drainUnicasts(boolean d)      {this.drain_unicasts=d;}
    public boolean            drainMulticasts()             {return drain_multicasts;}
    public void               setDrainMulticasts(boolean d) {this.drain_multicasts=d;}

    @Override
    public String executeRequest(String req) {
        boolean rc=switchToNewConfiguration(req);
        return String.valueOf(rc);
    }

    /** Triggers a switch to a new configuration. Returns true when the switch was successful, else false.
     * False means that all cluster members are still running the current configuration. */
    public boolean switchToNewConfiguration(String file) {
        String new_config=null;
        // 1. Read the contents of the file
        new_config=readFile(file);
        if(new_config == null) {
            log.error("%s: failed reading file %s", ch.address(), file);
            return false;
        }
        if(listener != null)
            listener.statusChange(0.0, ok(String.format("read %s", file)));

        List<Address> members=ch.view().getMembers();

        phases.clear();

        // 1. Insert VERSION(1) into the old stack
        Phase ph=new TwoPhaseCommit(this, KEY, "insert VERSION", null,
                                    String.format("%s %d", INSERT_VERSION, 1), ROLLBACK_INSERT_VERSION, null, timeout);
        phases.add(ph);

        // 2. Create the new channel in all cluster members, insert VERSION(2)
        ph=new TwoPhaseCommit(this, KEY, "create new channel", null,
                              createNewStack(new_config), ROLLBACK_NEW_STACK, null, timeout);
        phases.add(ph);

        // 3. Connect each member separately, so the order of the new view is the same as of the old view
        // https://redhat.atlassian.net/browse/JGRP-3051
        int expected_size=0;
        for(Address target: members) {
            expected_size++;
            ph=new TwoPhaseCommit(this, KEY, String.format("connect %s", target), target,
                                  String.format("%s %d", PREPARE_CONNECT, expected_size),
                                  ROLLBACK_CONNECT, null, timeout);
            phases.add(ph);
        }

        // 4. Replaces the receiver/up-handler with one which drops view changes, helping Infinispan to prevent rebalancing
        ph=new TwoPhaseCommit(this, KEY, "set receiver", null, SET_RECEIVER, ROLLBACK_RECEIVER, null, timeout);
        phases.add(ph);

        if(drain_unicasts || drain_multicasts) {
            // 5. (optionally) insert BLOCK protocol
            ph=new TwoPhaseCommit(this, KEY, "insert BLOCK protocol", null, INSERT_BLOCK, ROLLBACK_INSERT_BLOCK, null, timeout);
            phases.add(ph);

            // 6.1. (optionally) drain multicasts in the old stack
            if(drain_multicasts) {
                ph=createDrainPhase("drain old stack (multicasts)", true);
                phases.add(ph);
            }

            // 6.2. (optionally) drain unicasts in the old stack
            if(drain_unicasts) {
                ph=createDrainPhase("drain old stack (unicasts)", false);
                phases.add(ph);
            }
        }

        // 7. Switch to the new stack and destroy the old one
        ph=new TwoPhaseCommit(this, KEY, "switch to the new stack", null, SWITCH_TO_NEW_STACK, null, null, timeout);
        phases.add(ph);

        // 8. (optional) Unblock and remove BLOCK
        if(drain_unicasts || drain_multicasts) {
            ph=new TwoPhaseCommit(this, KEY, "unblocking BLOCK", null, UNBLOCK, null, null, timeout);
            phases.add(ph);
        }

        // 9. Destroy the old stack
        ph=new TwoPhaseCommit(this, KEY, "destroying old stack", null, DESTROY_OLD_STACK, null, null, timeout);
        phases.add(ph);

        // 10. Restore the original receiver / up-handler to receive view changes in the new stack (*none* from the old stack)
        ph=new TwoPhaseCommit(this, KEY, "restore original receiver", null, RESTORE_ORIGINAL_RECEIVER, null, null, timeout);
        phases.add(ph);

        int incr=100 / phases.size(), p=0;
        while(!phases.isEmpty()) {
            Phase phase=phases.get(0);
            long start=System.nanoTime();
            boolean success=phase.execute(true);
            long time=System.nanoTime()-start;
            p+=incr;
            notifyListener(listener, phase, success, time, p);
            if(success) {
                Phase processed=phases.remove(0);
                completed_phases.add(0, processed);
            }
            else {
                rollbackCompletedPhases();
                phases.clear();
                return false;
            }
        }
        return true;
    }

    protected Phase createDrainPhase(String name, boolean mcasts) {
        Function<ActionPhase,Tuple<Boolean,String>> fun=ah -> {
            DrainHandler dh=ch.admin().get(DrainHandler.KEY);
            boolean success=dh.drain(mcasts);
            String results=dh.results();
            return new Tuple<>(success, results);
        };
        return new ActionPhase(this, KEY, name, fun);
    }

    @Override
    public void handleRequest(Message msg, AdminHeader hdr) {
        String s=msg.getObject();
        String cmd=Util.parse(s, 0);

        log.debug("%s received command %s", ch.address(), cmd);
        switch(cmd) {
            case INSERT_VERSION:
                int ver=Integer.parseInt(s.substring(INSERT_VERSION.length()).trim());
                insertVersion(ver, msg.src());
                break;
            case ROLLBACK_INSERT_VERSION:
                ProtocolStack stack=ch.stack();
                stack.removeProtocol(VERSION.class);
                break;
            case INSERT_BLOCK:
                insertBlock(new BLOCK(), msg.src());
                break;
            case ROLLBACK_INSERT_BLOCK:
                stack=ch.stack();
                BLOCK block=stack.findProtocol(BLOCK.class);
                if(block != null) {
                    block.unblock();
                    Util.waitUntilTrue(2000, 50, () -> block.blocked() == 0);
                    stack.removeProtocol(block);
                }
                break;
            case CREATE_NEW_STACK:
                if(tmp_channel != null && tmp_channel.isOpen()) {
                    sendResponse(KEY, new ObjectMessage(msg.src(), "OK: new channel already created").flag(OOB));
                    return;
                }
                handleCreateNewStack(s.substring(cmd.length()).trim(), msg.src());
                break;
            case ROLLBACK_NEW_STACK:
                if(tmp_channel != null) {
                    Util.close(tmp_channel);
                    tmp_channel=null;
                }
                break;
            case PREPARE_CONNECT:
                if(tmp_channel != null && tmp_channel.isConnected()) {
                    sendResponse(KEY, new ObjectMessage(msg.src(), "OK: new channel already connected").flag(OOB));
                    return;
                }
                handleConnect(s.substring(cmd.length()), msg.src());
                break;
            case ROLLBACK_CONNECT:
                Util.close(tmp_channel);
                break;
            case SET_RECEIVER:
                orig_receiver=ch.getReceiver();
                orig_up_handler=ch.getUpHandler();
                if(orig_receiver != null) {
                    DroppingInvocationHandler h=new DroppingInvocationHandler(orig_receiver, VIEW_ACCEPTED);
                    Receiver rec=(Receiver)Proxy.newProxyInstance(Thread.currentThread().getContextClassLoader(),
                                                                  new Class<?>[]{Receiver.class}, h);
                    ch.setReceiver(rec);
                }
                if(orig_up_handler != null) {
                    DroppingInvocationHandler h=new DroppingInvocationHandler(orig_up_handler, UP_EVT);
                    UpHandler up_h=(UpHandler)Proxy.newProxyInstance(Thread.currentThread().getContextClassLoader(),
                                                                     new Class<?>[]{UpHandler.class}, h);
                    ch.setUpHandler(up_h);
                }
                String f=String.format("%s receiver (%s) / up_handler (%s) set successfully",
                                       OK, orig_receiver != null? orig_receiver.getClass().getSimpleName() : "null",
                                       orig_up_handler != null? orig_up_handler.getClass().getSimpleName() : "null");
                sendResponse(KEY, new ObjectMessage(msg.src(), f).flag(OOB));
                break;
            case ROLLBACK_RECEIVER:
                ch.receiver(orig_receiver); // original_receiver=null;
                ch.setUpHandler(orig_up_handler);
                orig_receiver=null;
                orig_up_handler=null;
                break;
            case SWITCH_TO_NEW_STACK:
                handleSwitch();
                sendResponse(KEY, new ObjectMessage(msg.src(), ok("switched to new stack")).flag(OOB));
                break;
            case UNBLOCK:
                handleUnblock();
                sendResponse(KEY, new ObjectMessage(msg.src(), ok("unblocked BLOCK")).flag(OOB));
                break;
            case DESTROY_OLD_STACK:
                handleDestroyOldStack();
                sendResponse(KEY, new ObjectMessage(msg.src(), ok("destroyed old stack")).flag(OOB));
                break;
            case RESTORE_ORIGINAL_RECEIVER:
                handleRestoreOriginalReceiver();
                sendResponse(KEY, new ObjectMessage(msg.src(), ok("restored original receiver")).flag(OOB));
                break;
            default:
                log.error("%s: request %s not known", ch.address(), cmd);
        }
    }

    @Override
    public void handleResponse(Message msg, AdminHeader hdr) {
        String s=msg.getObject();
        Phase phase=phases.isEmpty()? null : phases.get(0);
        if(phase != null)
            phase.handleResponse(msg.src(), s);
    }

    /**
     * Gets the version and config. Creates a new protocol stack with the old channel's address injected into it. Adds
     * VERSION (with the received version) above the transport. Then the up_handler and receiver of the old channel
     * are nulled (and saved for later).<br/>
     * On a rollback, the new stack is destroyed and the up_handler and receiver of the old channel are re-inserted.
     * <br/>
     * On a commit, the new protocol stack is set in the existing channel and up_handler and receiver are re-inserted.
     * The old stack is then destroyed.
     */
    protected boolean handleCreateNewStack(String cfg, Address sender) {
        try {
            // Create the new stack
            tmp_channel=createNewChannel(2, cfg, ch.name());
            log.debug("%s: new channel created successfully: %s", ch.address(), tmp_channel);
            String f=ok(String.format("new channel created successfully: %s", tmp_channel));
            sendResponse(KEY, new ObjectMessage(sender, f).flag(OOB));
        }
        catch(Exception e) {
            String f=fail(e.getMessage());
            log.error(f);
            sendResponse(KEY, new ObjectMessage(sender, f).flag(OOB));
            Util.close(tmp_channel);
            return false;
        }
        return false;
    }

    /**
     * Connects the channel and waits for expected_members. Returns true if cluster size == expected_members, false
     * oherwise
     */
    protected boolean handleConnect(String s, Address sender) {
        AddressGenerator gen=ch::address;
        String ok="%s connected %s successfully, %d members: %s (expected: %d)",
          fail="%s failed connecting %s, %d members: %s (expected: %d)";
        int expected_members=Integer.parseInt(s.trim());
        GMS gms=null;
        boolean print_addr=true;
        try {
            // Inject the *same* address as the old channel into the new channel. This prevents rebalancing in
            // Infinispan when switching to the new cluster
            final JChannel tmp=tmp_channel;
            tmp.addAddressGenerator(gen);
            gms=tmp.stack().findProtocol(GMS.class);
            if(gms != null) {
                print_addr=gms.printLocalAddress();
                gms.printLocalAddress(false);
            }
            tmp.connect(ch.clusterName());
            BooleanSupplier cond=() -> tmp.view() != null && tmp.view().size() == expected_members;
            boolean success=Util.waitUntilTrue(timeout, 100, cond);
            View v=tmp.view();
            String f;
            if(success) {
                f=String.format(ok, OK, tmp.name(), v.size(), v, expected_members);
                log.debug(f);
                sendResponse(KEY, new ObjectMessage(sender, f).flag(OOB));
            }
            else {
                f=String.format(fail, FAIL, tmp.name(), v.size(), v, expected_members);
                log.error(f);
                sendResponse(KEY, new ObjectMessage(sender, f).flag(OOB));
                Util.close(tmp_channel);
            }
        }
        catch(Exception e) {
            String f=fail(e.getMessage());
            log.error(f);
            sendResponse(KEY, new ObjectMessage(sender, f).flag(OOB));
            Util.close(tmp_channel);
            return false;
        }
        finally {
            if(tmp_channel != null)
                tmp_channel.removeAddressGenerator(gen);
            if(gms != null)
                gms.printLocalAddress(print_addr);
        }
        return false;
    }

    /** Make channel use the new stack, delete the old stack. This operation must not fail, as it cannot be recovered! */
    protected void handleSwitch() {
        ProtocolStack new_stack=tmp_channel.stack();
        old_stack=ch.stack();

        // Move BLOCK (with all blocked sender threads) to the new stack, either under FORK (if present) or at the top
        final BLOCK block=old_stack.findProtocol(BLOCK.class); // guaranteed to be in old_stack
        // this will be the new top_prot of old_stack
        Protocol next_prot=block != null? block.downProt() : old_stack.getTopProtocol();

        // in-flight messages will still be received by the old_stack and passed up to ch (bypassing BLOCK)
        next_prot.setUpProtocol(old_stack);

        if(block != null) {
            // Move BLOCK (from the old) into the new stack. The old stack still points to it as top_prot
            insertBlock(block, new_stack);
        }

        // The channel now points to the new stack (with BLOCK in it). New messages will be sent over the new stack
        // (and block)
        ch.stack(new_stack);

        // The old stack needs to change top_prot from BLOCK -> BLOCK.down_prot
        old_stack.topProtocol(next_prot);
    }

    protected void handleUnblock() {
        ProtocolStack new_stack=ch.stack();
        BLOCK block=new_stack.findProtocol(BLOCK.class);
        // Unblock the sender threads; they will send their messages via the new stack
        block.unblock();
        removeBlock(block, new_stack);

        // Make sure all blocked threads have been unblocked and sent their messages
        Util.waitUntilTrue(2000, 50, () -> block.blocked() == 0);
        TP tp=ch.stack().getTransport();
        tp.unregisterProbeHandler(JChannelProbeHandler.class);
        tp.registerProbeHandler(ch.probeHandler());
    }

    protected void handleDestroyOldStack() {
        TimeScheduler timer=ch.stack().transport().getTimer();

        Runnable r=() -> {
            // Move the old stack to tmp_channel and then close tmp_channel
            tmp_channel.stack(old_stack); // from now on, the old stack won't deliver messages to 'ch' anymore
            Util.close(tmp_channel);
            tmp_channel=null;
            old_stack=null;
        };
        timer.schedule(r, timeout, TimeUnit.MILLISECONDS);
    }

    protected void handleRestoreOriginalReceiver() {
        if(orig_receiver != null) {
            ch.receiver(orig_receiver);
            orig_receiver=null;
        }
        if(orig_up_handler != null) {
            ch.setUpHandler(orig_up_handler);
            orig_up_handler=null;
        }
    }

    protected static String print(ResponseCollector<String> r) {
        Map<Address, String> results=r.getResults();
        return results.entrySet().stream()
          .map(e -> String.format("     %s: %s", e.getKey(), e.getValue() == null? "<timed out>" : e.getValue()))
          .collect(Collectors.joining("\n"));
    }

    protected static String createNewStack(String new_config) {
        return String.format("%s %s", CREATE_NEW_STACK, new_config);
    }

    protected static JChannel createNewChannel(int version, String config, String name) throws Exception {
        try(ByteArrayDataInputStream in=new ByteArrayDataInputStream(config.getBytes())) {
            JChannel new_ch=new JChannel(in).name(name);
            VERSION v=new VERSION().version(version);
            new_ch.stack().insertProtocol(v, ProtocolStack.Position.ABOVE, TP.class);
            return new_ch;
        }
    }

    /** Rolls back already completed phases if a later phase fails (latest completed first) */
    protected void rollbackCompletedPhases() {
        log.trace("%s: rolling back phases %s",
                  ch.address(), completed_phases.stream().map(Phase::name).collect(Collectors.joining(", ")));
        for(Phase phase: completed_phases)
            phase.performRollback();
        completed_phases.clear();
    }

    protected static String readFile(String filename) {
        InputStream input=Util.getResourceAsStream(filename, Thread.currentThread().getContextClassLoader());
        return Util.readContents(input);
    }

    protected void insertVersion(int ver, Address sender) {
        try {
            ProtocolStack stack=ch.stack();
            // remove all VERSION protocols
            while(stack.removeProtocol(VERSION.class) != null)
                ;
            VERSION version=new VERSION().version(ver);
            stack.insertProtocol(version, ProtocolStack.Position.ABOVE, TP.class);
            sendResponse(KEY, new ObjectMessage(sender, ok("VERSION inserted successfully")).flag(OOB));
        }
        catch(Exception e) {
            sendResponse(KEY, new ObjectMessage(sender, fail(e.getMessage())).flag(OOB));
        }
    }

    protected void insertBlock(BLOCK block, Address sender) {
        try {
            insertBlock(block, ch.stack());
            sendResponse(KEY, new ObjectMessage(sender, ok("BLOCK inserted successfully")).flag(OOB));
        }
        catch(Throwable e) {
            sendResponse(KEY, new ObjectMessage(sender, fail(e.getMessage())).flag(OOB));
        }
    }

    protected static void insertBlock(BLOCK block, ProtocolStack stack) {
        Protocol prot=stack.findProtocol(FORK.class);
        if(prot != null) // If FORK is present -> insert BLOCK just below FORK
            stack.insertProtocolInStack(block, prot, ProtocolStack.Position.BELOW);
        else
            stack.insertProtocolAtTop(block, false);
    }

    protected static void removeBlock(BLOCK block, ProtocolStack stack) {
        Protocol down=block.downProt(), up=block.upProt();
        // the protocol above BLOCK needs to point to the protocol below BLOCK:
        block.upProt().downProt(down);

        // the protocol below BLOCK needs to point to the protocol above BLOCK
        block.downProt().upProt(up);
        stack.topProtocol(down);
    }

    protected void notifyListener(SwitchListener listener, Phase ph, boolean success, long time, double p) {
        if(listener == null)
            return;
        String f=String.format("%s: %s %s in %s", success? "OK" : "FAIL", ph.name(),
                               success? "completed successfully" : "failed", Util.printTime(time));
        if((!success || verbose && !(ph instanceof OnePhase)))
            f=String.format("%s, results:\n%s", f, ph.results());
        listener.statusChange(p, f);
    }


    protected record DroppingInvocationHandler(Object target, Method... excluded_methods) implements InvocationHandler {
        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if(method != null && Util.contains(method, excluded_methods))
                return null;
            return method.invoke(target, args);
        }
    }
}
