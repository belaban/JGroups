package org.jgroups.admin;

import org.jgroups.*;
import org.jgroups.protocols.BLOCK;
import org.jgroups.protocols.FORK;
import org.jgroups.protocols.TP;
import org.jgroups.protocols.VERSION;
import org.jgroups.stack.AddressGenerator;
import org.jgroups.stack.DiagnosticsHandler;
import org.jgroups.stack.Protocol;
import org.jgroups.stack.ProtocolStack;
import org.jgroups.util.ByteArrayDataInputStream;
import org.jgroups.util.ResponseCollector;
import org.jgroups.util.Util;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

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
    public static final String     ROLLBACK_INSERT_BLOCK="rollback-insert-block";
    // | version=<version> | cfg=<config (String)> |
    public static final String     CREATE_NEW_STACK="create-new-stack";
    public static final String     ROLLBACK_NEW_STACK="rollback-new-stack";

    public static final String     PREPARE_CONNECT="prepare-connect"; // | expected cluster size |
    public static final String     ROLLBACK_CONNECT="rollback-connect";
    public static final String     SWITCH="switch-to-new-stack";

    public static final String     VERSION="version=";
    public static final String     CFG="cfg=";
    protected SwitchListener       listener;
    protected long                 timeout=10000; // ms
    protected List<Phase>          phases=new ArrayList<>(), completed_phases=new ArrayList<>();
    // used to create the new stack - deleted after successful switch ch/new_stack and tmp_channel/old_stack
    protected JChannel             tmp_channel;
    protected boolean              drain=true;


    public SwitchAdminHandler(JChannel ch) {
        super(ch);
    }

    public SwitchAdminHandler listener(SwitchListener l) {this.listener=l; return this;}
    public SwitchAdminHandler timeout(long t)            {this.timeout=t; return this;}
    public boolean            drain()                    {return drain;}
    public void               drain(boolean drain)       {this.drain=drain;}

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
            listener.statusChange(0.0, String.format("%s read %s", OK, file));

        List<Address> members=ch.view().getMembers();

        phases.clear();

        // 1. Insert VERSION(1) into the old stack
        Phase ph=new TwoPhaseCommit(this, KEY, "insert VERSION", null,
                                    String.format("%s %d", INSERT_VERSION, 1), ROLLBACK_INSERT_VERSION, null, timeout);
        phases.add(ph);

        // 2. Create the new channel in all cluster members, insert VERSION(2)
        ph=new TwoPhaseCommit(this, KEY, "create new channel", null,
                              createNewStack(new_config, 2), ROLLBACK_NEW_STACK, null, timeout);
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

        if(drain) {
            // 4. (optionally) insert BLOCK protocol
            ph=new TwoPhaseCommit(this, KEY, "insert BLOCK protocol", null, INSERT_BLOCK, ROLLBACK_INSERT_BLOCK, null, timeout);
            phases.add(ph);

            // 5. (optionally) drain the old stack
            ph=new ActionPhase(this, KEY, "drain old stack", a -> {
                DrainHandler dh=ch.admin().get(DrainHandler.KEY);
                return dh.drain();
            });
            phases.add(ph);
        }

        // 6. Switch to the new stack and destroy the old one
        ph=new OnePhase(this, KEY, "switch to the new stack", null, SWITCH, timeout);
        phases.add(ph);

        int incr=100 / phases.size(), p=0;
        while(!phases.isEmpty()) {
            Phase phase=phases.get(0);
            long start=System.nanoTime();
            boolean success=phase.execute();
            long time=System.nanoTime()-start;
            p+=incr;
            if(success) {
                notifyListener(listener, phase, success, time, p);
                Phase processed=phases.remove(0);
                completed_phases.add(0, processed);
            }
            else {
                notifyListener(listener, phase, success, time, p);
                rollbackCompletedPhases();
                phases.clear();
                return false;
            }
        }
        return true;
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
                insertBlock(msg.src(), new BLOCK());
                break;
            case ROLLBACK_INSERT_BLOCK:
                stack=ch.stack();
                BLOCK block=stack.findProtocol(BLOCK.class);
                if(block != null) {
                    block.unblock();
                    stack.removeProtocol(BLOCK.class);
                }
                break;
            case CREATE_NEW_STACK:
                if(tmp_channel != null && tmp_channel.isOpen()) {
                    sendResponse(KEY, new ObjectMessage(msg.src(), "OK: new channel already created"));
                    return;
                }
                handleCreateNewStack(s.substring(cmd.length()), msg.src());
                break;
            case ROLLBACK_NEW_STACK:
                if(tmp_channel != null) {
                    Util.close(tmp_channel);
                    tmp_channel=null;
                }
                break;
            case PREPARE_CONNECT:
                if(tmp_channel != null && tmp_channel.isConnected()) {
                    sendResponse(KEY, new ObjectMessage(msg.src(), "OK: new channel already connected"));
                    return;
                }
                handleConnect(s.substring(cmd.length()), msg.src());
                break;
            case ROLLBACK_CONNECT:
                Util.close(tmp_channel);
                break;
            case SWITCH:
                handleSwitch();
                break;
            default:
                log.warn("%s: request %s not known", ch.address(), cmd);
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
    protected boolean handleCreateNewStack(String s, Address sender) {
        String cfg=null;
        int    version;
        try {
            // parse version=X
            int len=VERSION.length();
            int index=s.indexOf(VERSION)+len, end=s.indexOf(' ', len+1);
            String str=s.substring(index, end);
            version=Integer.parseInt(str.trim());
            s=s.substring(end+1);

            // now parse cfg=<.../>
            len=CFG.length();
            index=s.indexOf(CFG)+len;
            cfg=s.substring(index);

            // Create the new stack
            tmp_channel=createNewChannel(version, cfg, ch.name());
            log.debug("%s: new channel created successfully: %s", ch.address(), tmp_channel);
            String f=String.format("%s new channel created successfully: %s", OK, tmp_channel);
            sendResponse(KEY, new ObjectMessage(sender, f));
        }
        catch(Exception e) {
            String f=String.format("%s %s", FAIL, e.getMessage());
            log.error(f);
            sendResponse(KEY, new ObjectMessage(sender, f));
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
        try {
            // Inject the *same* address as the old channel into the new channel. This prevents rebalancing in
            // Infinispan when switching to the new cluster
            final JChannel tmp=tmp_channel;
            tmp.addAddressGenerator(gen);
            tmp.connect(ch.clusterName());
            BooleanSupplier cond=() -> tmp.view() != null && tmp.view().size() == expected_members;
            boolean success=Util.waitUntilTrue(timeout, 100, cond);
            View v=tmp.view();
            String f;
            if(success) {
                f=String.format(ok, OK, tmp.name(), v.size(), v, expected_members);
                log.debug(f);
                sendResponse(KEY, new ObjectMessage(sender, f));
            }
            else {
                f=String.format(fail, FAIL, tmp.name(), v.size(), v, expected_members);
                log.error(f);
                sendResponse(KEY, new ObjectMessage(sender, f));
                Util.close(tmp_channel);
            }
        }
        catch(Exception e) {
            String f=String.format("%s %s", FAIL, e.getMessage());
            log.error(f);
            sendResponse(KEY, new ObjectMessage(sender, f));
            Util.close(tmp_channel);
            return false;
        }
        finally {
            if(tmp_channel != null)
                tmp_channel.removeAddressGenerator(gen);
        }
        return false;
    }

    /** Make channel use the new stack, delete the old stack */
    protected void handleSwitch() {
        if(tmp_channel == null) { // this should not happen
            log.error("%s: new stack is null", ch.address());
            return;
        }
        ProtocolStack old_stack=ch.stack(), new_stack=tmp_channel.stack();
        // Move BLOCK (with all blocked sender threads) to the new stack, either under FORK (if present) or at the top
        final BLOCK block=old_stack.findProtocol(BLOCK.class); // guaranteed to be in old_stack
        Protocol next_prot=block.getDownProtocol();
        moveBLOCK(block, new_stack);

        // The channel now points to the new stack (with BLOCK in it)
        ch.stack(new_stack);

        // The old stack needs to change top_prot from BLOCK -> BLOCK.down_prot
        old_stack.topProtocol(next_prot);
        next_prot.setUpProtocol(old_stack);

        // Unblock the sender threads; they will send via the new stack
        block.unblock();
        // Make sure all blocked threads have
        Util.waitUntilTrue(2000, 50, () -> block.blocked() == 0);
        ch.stack().removeProtocol(block);
        ch.stack().removeProtocol(VERSION.class);

        // Move the old stack to tmp_channel and then close tmp_channel
        tmp_channel.stack(old_stack);
        Util.close(tmp_channel);
        tmp_channel=null;
        DiagnosticsHandler.ProbeHandler ph=new JChannelProbeHandler(ch);
        ch.probeHandler(ph);
        TP tp=ch.stack().getTransport();
        tp.unregisterProbeHandler(ph.getClass());
        tp.registerProbeHandler(ph);
    }

    protected static String print(ResponseCollector<String> r) {
        Map<Address, String> results=r.getResults();
        return results.entrySet().stream()
          .map(e -> String.format("     %s: %s", e.getKey(), e.getValue() == null? "<timed out>" : e.getValue()))
          .collect(Collectors.joining("\n"));
    }

    protected static String createNewStack(String new_config, int version) {
        return String.format("%s version=%d cfg=%s", CREATE_NEW_STACK, version, new_config);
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
            VERSION version=stack.findProtocol(VERSION.class);
            if(version == null) {
                version=new VERSION().version(ver);
                stack.insertProtocol(version, ProtocolStack.Position.ABOVE, TP.class);
                sendResponse(KEY, new ObjectMessage(sender, "OK: VERSION inserted successfully"));
            }
            else
                sendResponse(KEY, new ObjectMessage(sender, "OK: VERSION already present"));
        }
        catch(Exception e) {
            sendResponse(KEY, new ObjectMessage(sender, String.format("%s %s", FAIL, e.getMessage())));
        }
    }

    protected void insertBlock(Address sender, BLOCK block) {
        try {
            _insertBlock(block, ch.stack());
            sendResponse(KEY, new ObjectMessage(sender, "OK: BLOCK inserted successfully"));
        }
        catch(Throwable e) {
            sendResponse(KEY, new ObjectMessage(sender, String.format("%s %s", FAIL, e.getMessage())));
        }
    }

    protected static void _insertBlock(BLOCK block, ProtocolStack stack) {
        Protocol prot=stack.findProtocol(FORK.class);
        if(prot != null) {
            // If FORK is present -> insert BLOCK just below FORK
            stack.insertProtocolInStack(block, prot, ProtocolStack.Position.BELOW);
        }
        else
            stack.insertProtocolAtTop(block);
    }

    protected static void moveBLOCK(BLOCK block, ProtocolStack new_stack) {
        // Move BLOCK from the old to the new stack. The old stack still points to it as top_prot
        _insertBlock(block, new_stack);
    }

    protected static void notifyListener(SwitchListener listener, Phase ph, boolean success, long time, double p) {
        if(listener == null)
            return;
        String f=String.format("%s: %s %s", success? "OK" : "FAIL", ph.name(), success? "completed successfully" : "failed");
        if(ph instanceof TwoPhaseCommit)
            f=String.format("%s in %s, results:\n%s", f, Util.printTime(time), print(((TwoPhaseCommit)ph).rsps()));
        listener.statusChange(p, f);
    }

}
