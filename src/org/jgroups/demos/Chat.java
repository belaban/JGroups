package org.jgroups.demos;

import org.jgroups.*;
import org.jgroups.admin.*;
import org.jgroups.util.Util;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;

public class Chat implements Receiver {
    protected JChannel channel;
    protected static final String CLUSTER="chat";

    public void viewAccepted(View new_view) {
        System.out.println("** view: " + new_view);
    }

    public void receive(Message msg) {
        String line="[" + msg.getSrc() + "]: " + msg.getObject();
        System.out.println(line);
    }

    /** Method called from other app, injecting channel */
    public void start(JChannel ch) throws Exception {
        channel=ch;
        channel.setReceiver(this);
        channel.connect(CLUSTER);
        eventLoop();
        channel.close();
    }

    private void start(String props, String name, boolean nohup) throws Exception {
        try {
            channel=new JChannel(props).name(name);
            channel.setReceiver(this);
            channel.connect(CLUSTER);
        }
        catch(Exception ex) {
            Util.close(channel);
            throw ex;
        }

        if(!nohup) {
            eventLoop();
            channel.close();
        }
    }

    private void eventLoop() {
        channel.admin().register(PartitionHandler.KEY, new PartitionHandler(channel));
        channel.admin().register("chat", new AdminHandler(channel) {
            @Override
            public void handleRequest(Message msg, AdminHeader hdr) {
                String s=msg.getObject();
                if(s.startsWith("/X"))
                    System.exit(0);
            }

            @Override
            public void handleResponse(Message msg, AdminHeader hdr) {
            }
        });
        BufferedReader in=new BufferedReader(new InputStreamReader(System.in));
        while(true) {
            try {
                System.out.print("> "); System.out.flush();
                String line=in.readLine();
                if(line == null)
                    continue;
                if(line.toLowerCase().startsWith("/quit") || line.toLowerCase().startsWith("/exit"))
                    break;
                if(line.startsWith("/handlers")) {
                    System.out.printf("handlers:\n%s\n", channel.admin().print());
                    continue;
                }
                if(line.startsWith("/probe")) {
                    String cmd=line.substring("/probe".length()).trim();
                    ProbeAdminHandler h=channel.admin().get("probe");
                    h.sendProbeRequest(null, cmd);
                    continue;
                }
                if(line.equals("/s")) {
                    SwitchAdminHandler h=channel.admin().get("switch");
                    h.listener((p, m) -> System.out.printf("-- [switch / %.2f %% done]: %s\n", p, m));
                    long start=System.nanoTime();
                    boolean result=h.switchToNewConfiguration("/Users/bela/tcp-new.xml");
                    long time=System.nanoTime()-start;
                    System.out.printf("== result of attempting to switch to %s: %b (%s)\n",
                                      "tcp-new.xml", result, Util.printTime(time));
                    h.listener(null);
                    continue;
                }
                if(line.startsWith("/switch")) {
                    String new_config=line.substring("/switch".length()).trim();
                    SwitchAdminHandler h=channel.admin().get("switch");
                    h.listener((p, m) -> System.out.printf("-- [switch / %.2f %% done]: %s\n", p, m));
                    long start=System.nanoTime();
                    boolean result=h.switchToNewConfiguration(new_config);
                    long time=System.nanoTime()-start;
                    System.out.printf("== result of attempting to switch to %s: %b (%s)\n",
                                      new_config, result, Util.printTime(time));
                    h.listener(null);
                    continue;
                }
                if(line.startsWith("/view-into")) {
                    String rest=line.substring("/view-into".length()).trim();
                    List<String> l=Util.parseStringList(rest, " ");
                    String target=l.get(0), partitions=l.get(1);
                    PartitionHandler h=channel.admin().get(PartitionHandler.KEY);
                    h.injectView(target, partitions);
                }
                if(line.equals("/drain")) {
                    DrainHandler dh=channel.admin().get("drain");
                    long start=System.nanoTime();
                    boolean rc=dh.drain();
                    long time=System.nanoTime()-start;
                    System.out.printf("-- drain(%,d ms): success=%b (time: %s)\n", dh.timeout(), rc, Util.printTime(time));
                    continue;
                }
                if(line.startsWith("/view")) {
                    String partitions=line.substring("/view".length()).trim();
                    PartitionHandler ph=channel.admin().get(PartitionHandler.KEY);
                    ph.injectViews(partitions);
                    continue;
                }
                if(line.startsWith("/discard-from")) {
                    String discard_from=line.substring("/discard-from".length()).trim();
                    PartitionHandler ph=channel.admin().get(PartitionHandler.KEY);
                    ph.discardFrom(discard_from);
                    continue;
                }
                if(line.startsWith("/stop-discard")) {
                    PartitionHandler ph=channel.admin().get(PartitionHandler.KEY);
                    ph.stopDiscard();
                    continue;
                }
                if(line.startsWith("/merge")) {
                    String partitions=line.substring("/merge".length()).trim();
                    PartitionHandler ph=channel.admin().get(PartitionHandler.KEY);
                    ph.injectMergeView(partitions);
                    continue;
                }
                if(line.startsWith("/install-handler")) {
                    String s=line.substring("/install-handler".length()).trim();
                    Message msg=new ObjectMessage(null, String.format("%s %s", Admin.INSTALL_HANDLER, s))
                      .putHeader(Admin.ID, new AdminHeader(Admin.ADMIN_KEY, AdminHeader.Type.request));
                    channel.send(msg);
                    continue;
                }
                if(line.startsWith("/remove-handler")) {
                    String s=line.substring("/remove-handler".length()).trim();
                    Message msg=new ObjectMessage(null, String.format("%s %s", Admin.REMOVE_HANDLER, s))
                      .putHeader(Admin.ID, new AdminHeader(Admin.ADMIN_KEY, AdminHeader.Type.request));
                    channel.send(msg);
                    continue;
                }
                if(line.startsWith("/X")) {
                    Message msg=new ObjectMessage(null, "/X").putHeader(Admin.ID, new AdminHeader("chat", AdminHeader.Type.request));
                    channel.send(msg);
                    continue;
                }
                if(line.startsWith("/help")) {
                    System.out.println(cmdLineHelp());
                    continue;
                }
                Message msg=new ObjectMessage(null, line);
                channel.send(msg);
            }
            catch(IOException | IllegalArgumentException io_ex) {
                break;
            }
            catch(Exception ex) {
                ex.printStackTrace();
            }
        }
    }


    public static void main(String[] args) throws Exception {
        String  props="udp.xml";
        String  name=null;
        boolean nohup=false;

        for(int i=0; i < args.length; i++) {
            switch(args[i]) {
                case "-props" -> {
                    props=args[++i];
                    continue;
                }
                case "-name" -> {
                    name=args[++i];
                    continue;
                }
                case "-nohup" -> {
                    nohup=true;
                    continue;
                }
            }
            help();
            return;
        }

        Chat ch=new Chat();
        ch.start(props, name, nohup);
    }

    protected static void help() {
        System.out.println("Chat [-props XML config] [-name name] [-nohup]");
    }

    protected static String cmdLineHelp() {
        return """
          /help: this help
          /quit: exits this process
          /exit: exits this process
          /handlers: lists all registered handlers
          /probe <command>: invokes probe commands on all cluster members
          /switch <file>: switches to a new configuration (absolute path, or file must be found on the classpath)
          /drain: drains multicast and unicast messages from all cluster members.
          /view <views>: injects the views into the cluster.
                         Example: "/view A,B||C" injects view {A,B} into A and B, and C into C
          /view-into <targets> <view>: injects <view> into <targets>
                         Example: /view-into A,B A,B,C
          /discard-from <members>: discards messages from <members>
          /stop-discard: stops discarding messages from any members
          /merge <members>: merges the members into a single view. Example: /merge A,B,C
          /install-handler <key> <class>: installs a new handler under the given key in all cluster members
          /remove-handler <key>: removes the handler with the given key
          /X: terminates all cluster members
          """;
    }


}
