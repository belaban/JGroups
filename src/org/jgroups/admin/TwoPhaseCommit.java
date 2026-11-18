package org.jgroups.admin;

import org.jgroups.Address;
import org.jgroups.ObjectMessage;
import org.jgroups.util.ResponseCollector;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.jgroups.Message.Flag.OOB;

/**
 * Component which is used on the sender side. Sends a PREPARE command (string) to all members, waits for the results.
 * If a timeout occurred, or some of the results are "FAIL", then a ROLLBACK command is sent, else (if set) a
 * COMMIT command.
 * <br/>
 * Returns true or false accordingly.
 * @author Bela Ban
 * @since  5.6.0
 */
public class TwoPhaseCommit extends OnePhase {
    protected String                    rollback, commit;
    protected ResponseCollector<String> rsps;


    public String                    commit()                             {return commit;}
    public void                      commit(String commit)                {this.commit=commit;}
    public String                    rollback()                           {return rollback;}
    public void                      rollback(String rollback)            {this.rollback=rollback;}
    public ResponseCollector<String> rsps()                               {return rsps;}
    public void                      rsps(ResponseCollector<String> rsps) {this.rsps=rsps;}

    public TwoPhaseCommit(AdminHandler admin, String key, String name, Address dest,
                          String prepare, String rollback, String commit, long timeout) {
        super(admin, key, name, dest, prepare, timeout);
        this.rollback=rollback;
        this.commit=commit;
        this.rsps=new ResponseCollector<>(dest == null? admin.channel().view().getMembers() : List.of(dest));
    }

    @Override
    public boolean execute(boolean flag) {
        super.execute(flag); // send the prepare command as OOB; we're waiting for all responses
        boolean result=rsps.waitForAllResponses(timeout);

        // check responses for "FAIL: " instances
        if(result) // received responses from all members
            result=checkAllResponsesOK(rsps);
        if(result == false && rollback != null) {
            // send an async request and don't wait for responses
            admin.sendRequest(key, new ObjectMessage(dest, rollback).flag(OOB));
            return false;
        }
        if(commit != null)
            admin.sendRequest(key, new ObjectMessage(dest, commit).flag(OOB));
        return true;
    }

    public void performRollback() {
        if(rollback != null)
            admin.sendRequest(key, new ObjectMessage(dest, rollback).flag(OOB));
    }

    public void handleResponse(Address sender, String rsp) {
        rsps.add(sender, rsp);
    }

    @Override
    public String toString() {
        return String.format("%s (%s): rsps: %s", name, admin.channel().address(), rsps);
    }

    @Override
    public String results() {
        Map<Address, String> results=rsps.getResults();
        return results.entrySet().stream()
          .map(e -> String.format("%s: %s", e.getKey(), e.getValue() == null? "<timed out>" : e.getValue()))
          .collect(Collectors.joining("\n"));
    }

    private static boolean checkAllResponsesOK(ResponseCollector<String> rsps) {
        Map<Address,String> results=rsps.getResults();
        return results.values().stream().allMatch(r -> r.startsWith(AdminHandler.OK));
    }
}
