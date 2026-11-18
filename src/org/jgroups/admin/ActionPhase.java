package org.jgroups.admin;

import org.jgroups.Address;
import org.jgroups.util.Tuple;

import java.util.Objects;
import java.util.function.Function;

/**
 * Phase which returns the result of invoking an action, ie. a method
 * @author Bela Ban
 * @since  5.6.0
 */
public class ActionPhase extends Phase {
    protected final Function<ActionPhase,Tuple<Boolean,String>> action;
    protected String result;

    public ActionPhase(AdminHandler admin, String key, String name, Function<ActionPhase,Tuple<Boolean,String>> action) {
        super(admin, key, name);
        this.action=Objects.requireNonNull(action);
    }

    public String                                      result() {return result;}
    public Function<ActionPhase,Tuple<Boolean,String>> action() {return action;}

    @Override
    public boolean execute(boolean ignored) {
        Tuple<Boolean, String> tuple=action().apply(this);
        result=tuple.val2();
        return tuple.val1();
    }

    @Override
    public void performRollback() {
    }

    @Override
    public void handleResponse(Address sender, String rsp) {
    }

    @Override
    public String results() {
        return result != null? result : "";
    }
}
