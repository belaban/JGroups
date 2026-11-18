package org.jgroups.admin;

import org.jgroups.Address;

import java.util.Objects;
import java.util.function.Function;

/**
 * Phase which returns the result of invoking an action, ie. a method
 * @author Bela Ban
 * @since  5.6.0
 */
public class ActionPhase extends Phase {
    protected final Function<ActionPhase,Boolean> action;

    public ActionPhase(AdminHandler admin, String key, String name, Function<ActionPhase,Boolean> action) {
        super(admin, key, name);
        this.action=Objects.requireNonNull(action);
    }

    public Function<ActionPhase,Boolean> action() {
        return action;
    }

    @Override
    public boolean execute() {
        return action().apply(this);
    }

    @Override
    public void performRollback() {
    }

    @Override
    public void handleResponse(Address sender, String rsp) {
    }
}
