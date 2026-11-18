package org.jgroups.admin;

import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.logging.Log;
import org.jgroups.logging.LogFactory;

/**
 * Handles requests / responses in {@link Admin}
 * @author Bela Ban
 * @since  5.6.0
 */
public abstract class AdminHandler {
    public static final String OK="OK: ", FAIL="FAIL: ";
    protected final JChannel   ch;
    protected final Log        log=LogFactory.getLog(getClass());

    protected AdminHandler(JChannel ch) {
        this.ch=ch;
    }

    public JChannel channel() {return ch;}

    public String executeRequest(String req) {
        return String.format("%s request %s is not known", this.getClass().getSimpleName(), req);
    }

    public void sendRequest(String key, Message msg) {
        sendRequest(key, msg, null);
    }

    public void sendRequest(String key, Message msg, String command) {
        try {
            msg.putHeader(Admin.ID, new AdminHeader(key, AdminHeader.Type.request, command));
            ch.send(msg);
        }
        catch(Exception e) {
            log.error("%s: failed sending request: %s", ch.address(), e.getMessage());
        }
    }

    public void sendResponse(String key, Message msg) {
        sendResponse(key, msg, null);
    }

    public void sendResponse(String key, Message msg, String command) {
        try {
            msg.putHeader(Admin.ID, new AdminHeader(key, AdminHeader.Type.response, command));
            ch.send(msg);
        }
        catch(Exception e) {
            log.error("%s: failed sending response: %s", ch.address(), e.getMessage());
        }
    }

    public void handleMessage(Message msg, AdminHeader hdr) {
        switch(hdr.type()) {
            case request -> handleRequest(msg, hdr);
            case response -> handleResponse(msg, hdr);
        }
    }

    public abstract void handleRequest(Message msg, AdminHeader hdr);

    public abstract void handleResponse(Message msg, AdminHeader hdr);

    protected static String ok(String msg) {
        return String.format("%s %s", OK, msg);
    }

    protected static String fail(String msg) {
        return String.format("%s %s", FAIL, msg);
    }
}
