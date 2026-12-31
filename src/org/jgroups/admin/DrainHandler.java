package org.jgroups.admin;

import org.jgroups.*;
import org.jgroups.util.AsyncResponseCollector;
import org.jgroups.util.ResponseCollector;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.jgroups.Message.Flag.OOB;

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

    /**
     * Drains multicasts or unicasts
     * @param drain_multicasts If true, multicasts are drained, else unicasts
     * @return True if successful, else false
     */
    public boolean drain(boolean drain_multicasts) {
        log.trace("%s: sending %s to %s", ch.address(), START_DRAIN, ch.view().getMembers());
        start_drain_rsps.reset(ch.view().getMembers());
        sendRequest(KEY, new ObjectMessage(null, drain_multicasts).flag(OOB), START_DRAIN);
        return start_drain_rsps.waitForAllResponses(timeout);
    }

    public boolean drainMulticasts() {
        return drain(true);
    }

    public boolean drainUnicasts() {
        return drain(false);
    }

    @Override
    public void handleRequest(Message msg, AdminHeader hdr) {
        log.trace("%s: received %s request from %s", ch.address(), hdr.command, msg.src());
        switch(hdr.command) {
            case START_DRAIN -> handleStartDrainRequest(msg.src(), msg.getObject());
            case DRAIN       -> sendResponse(KEY, new ObjectMessage(msg.src(), OK).flag(OOB), DRAIN_OK);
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

    public String results() {
        return start_drain_rsps.getResults().entrySet().stream()
          .map(e -> {
              String val=e.getValue();
              return String.format("%s: %s", e.getKey(), val != null? val : "<timeout>");
          })
          .collect(Collectors.joining("\n"));
    }

    protected void handleStartDrainRequest(Address sender, boolean drain_multicasts) {
        List<Address> members=ch.view().getMembers();
        drain_rsps.reset(members);
        drain_rsps.thenAccept(r -> sendStartDrainOKResponse(sender, r));
        sendDrainRequest(drain_multicasts? null : members); // send (multicast or unicast) DRAIN request
    }

    protected void sendDrainRequest(List<Address> members) {
        log.trace("%s: sending %s drain to all members", ch.address(), members == null? "multicast" : "unicast");
        if(members == null)
            sendRequest(KEY, new EmptyMessage(null), DRAIN); // this message MUST NOT be OOB
        else {
            for(Address dest: members)
                sendRequest(KEY, new EmptyMessage(dest), DRAIN); // this message MUST NOT be OOB
        }
    }

    protected void sendStartDrainOKResponse(Address dest, Map<Address,? super String> m) {
        sendResponse(KEY, new ObjectMessage(dest, ok(m.toString())).flag(OOB), START_DRAIN_OK);
    }
}
