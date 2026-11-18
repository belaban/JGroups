package org.jgroups.admin;

import org.jgroups.*;
import org.jgroups.util.AsyncResponseCollector;
import org.jgroups.util.ResponseCollector;

import java.util.List;
import java.util.Map;

/**
 * Drains regular unicast and multicast messages as described in docs/design/MessageDraining.txt.
 * <br/>
 * JIRA: https://redhat.atlassian.net/browse/JGRP-3049
 * @author Bela Ban
 * @since  5.6.0
 */
public class DrainHandler extends AdminHandler {
    public static final String KEY="drain";
    public static final String START_DRAIN="start-drain";
    public static final String START_DRAIN_OK="start-drain-ok";
    public static final String DRAIN="drain";
    public static final String DRAIN_OK="drain-ok";

    protected long                                 timeout=10000; // ms to wait for all DRAIN_OK responses
    protected final ResponseCollector<String>      start_drain_rsps=new ResponseCollector<>();
    protected final AsyncResponseCollector<String> drain_rsps=new AsyncResponseCollector<>();

    public long         timeout()       {return timeout;}
    public DrainHandler timeout(long t) {this.timeout=t; return this;}


    public DrainHandler(JChannel ch) {
        super(ch);
    }

    /** Drains all _regular_ multicast and unicast messages */
    public boolean drain() {
        log.trace("%s: sending %s to %s", ch.address(), START_DRAIN, ch.view().getMembers());
        start_drain_rsps.reset(ch.view().getMembers());
        sendRequest(KEY, new EmptyMessage(null), START_DRAIN);
        return start_drain_rsps.waitForAllResponses(timeout);
    }

    @Override
    public void handleRequest(Message msg, AdminHeader hdr) {
        log.trace("%s: received %s request from %s", ch.address(), hdr.command, msg.src());
        switch(hdr.command) {
            case START_DRAIN -> handleStartDrainRequest(msg.src());
            case DRAIN       -> sendResponse(KEY, new ObjectMessage(msg.src(), OK), DRAIN_OK);
        }
    }

    @Override
    public void handleResponse(Message msg, AdminHeader hdr) {
        log.trace("%s: received %s response from %s", ch.address(), hdr.command(), msg.src());
        switch(hdr.command()) {
            case DRAIN_OK       -> drain_rsps.add(msg.src(), msg.getObject());
            case START_DRAIN_OK -> start_drain_rsps.add(msg.src(), msg.getObject());
        }
    }

    protected void handleStartDrainRequest(Address sender) {
        List<Address> members=ch.view().getMembers();
        drain_rsps.reset(members);
        drain_rsps.thenAccept(r -> {
            drain_rsps.reset(members);
            drain_rsps.thenAccept(m -> sendStartDrainOKResponse(sender, m));
            sendDrainRequest(members); // unicast DRAIN requests to all members
        });
        sendDrainRequest(null); // multicast DRAIN request
    }

    protected void sendDrainRequest(List<Address> members) {
        log.trace("%s: sending %s drain to all members", ch.address(), members == null? "multicast" : "unicast");
        if(members == null)
            sendRequest(KEY, new EmptyMessage(null), DRAIN);
        else {
            for(Address dest: members)
                sendRequest(KEY, new EmptyMessage(dest), DRAIN);
        }
    }

    protected void sendStartDrainOKResponse(Address dest, Map<Address,? super String> m) {
        sendResponse(KEY, new ObjectMessage(dest, String.format("%s %s", OK, m.toString())), START_DRAIN_OK);
    }
}
