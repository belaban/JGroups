package org.jgroups.admin;

import org.jgroups.Address;

/**
 * Base class for all phases
 * @author Bela Ban
 * @since  5.6.0
 */
public abstract class Phase {
    protected AdminHandler admin;
    protected String       key;
    protected String       name;

    public Phase(AdminHandler admin, String key, String name) {
        this.admin=admin;
        this.key=key;
        this.name=name;
    }

    public AdminHandler admin()               {return admin;}
    public void         admin(AdminHandler a) {this.admin=a;}
    public String       key()                 {return key;}
    public void         key(String key)       {this.key=key;}
    public String       name()                {return name;}
    public void         name(String name)     {this.name=name;}

    public abstract boolean execute(boolean oob);
    public abstract void    performRollback();
    public abstract void    handleResponse(Address sender, String rsp);
    public abstract String  results();
}
