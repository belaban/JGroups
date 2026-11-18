package org.jgroups.admin;

import org.jgroups.Address;
import org.jgroups.Message;
import org.jgroups.ObjectMessage;

import java.util.Objects;

/**
 * Sends a single command
 * @author Bela Ban
 * @since  5.6.0
 */
public class OnePhase extends Phase {
    protected Address      dest;
    protected String       prepare;
    protected long         timeout;

    public OnePhase(AdminHandler admin, String key, String name, Address dest, String prepare, long timeout) {
        super(admin, key, name);
        this.admin=admin;
        this.key=key;
        this.dest=dest;
        this.name=name;
        this.prepare=Objects.requireNonNull(prepare);
        this.timeout=timeout;
    }

    public Address      dest()                {return dest;}
    public void         dest(Address dest)    {this.dest=dest;}
    public String       prepare()             {return prepare;}
    public void         prepare(String p)     {this.prepare=p;}
    public long         timeout()             {return timeout;}
    public void         timeout(long t)       {this.timeout=t;}

    @Override
    public boolean execute(boolean oob) {
        Message msg=new ObjectMessage(dest, prepare);
        if(oob)
            msg.setFlag(Message.Flag.OOB);
        admin.sendRequest(key, msg);
        return true;
    }

    public void performRollback() {
    }

    public void handleResponse(Address sender, String rsp) {
    }

    @Override
    public String results() {
        return "";
    }
}
