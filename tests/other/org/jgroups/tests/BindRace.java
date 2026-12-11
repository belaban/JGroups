package org.jgroups.tests;

import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;

/**
 * @author Bela Ban
 * @since x.y
 */
public class BindRace {
   public static void main(String[] a) throws Exception {
      InetAddress addr = InetAddress.getLoopbackAddress();
      int p = 47800;
      Method getImpl = ServerSocket.class.getDeclaredMethod("getImpl");
      getImpl.setAccessible(true);
      Class<?> si = Class.forName("java.net.SocketImpl");
      Method bind = si.getDeclaredMethod("bind", InetAddress.class, int.class);
      Method listen = si.getDeclaredMethod("listen", int.class);
      bind.setAccessible(true); listen.setAccessible(true);

      ServerSocket a1 = new ServerSocket();
      a1.setReuseAddress(true);
      ServerSocket a2 = new ServerSocket();
      a2.setReuseAddress(true);
      Object i1 = getImpl.invoke(a1), i2 = getImpl.invoke(a2);
      // Interleaving: both agents bind() before either listen()s
      bind.invoke(i2, addr, p); System.out.println("a2 bind(" + p + ") OK");
      bind.invoke(i1, addr, p); System.out.println("a1 bind(" + p + ") OK  <- allowed with SO_REUSEADDR, nobody listening yet");
      listen.invoke(i1, 50);    System.out.println("a1 listen OK");
      try { listen.invoke(i2, 50); } catch (Exception e) { System.out.println("a2 listen FAILED: " + e.getCause()); }
      // Now JGroups Util.bind loop continues with the same socket on the next ports
      /*try {
         org.jgroups.util.Util.bind(a2, addr, p + 1, p + 10);
      } catch (Exception e) { System.out.println("a2 Util.bind(" + (p+1) + ".." + (p+10) + "): " + e); }*/
   }
}
