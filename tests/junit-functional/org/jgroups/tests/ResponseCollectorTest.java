
package org.jgroups.tests;


import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.util.AsyncResponseCollector;
import org.jgroups.util.ResponseCollector;
import org.jgroups.util.Util;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;


/**
 * Tests {@link ResponseCollector} and {@link org.jgroups.util.AsyncResponseCollector}
 * @author Bela Ban
 */
@Test(groups=Global.FUNCTIONAL)
public class ResponseCollectorTest {
    static final Address a=Util.createRandomAddress("A"),
                         b=Util.createRandomAddress("B"),
                         c=Util.createRandomAddress("C");


    public void testAdd() {
        ResponseCollector<Integer> coll=new ResponseCollector<>(a, b, c);
        coll.add(a, 1);
        System.out.println("coll = " + coll);
        assert coll.size() == 3;
        assert !coll.hasAllResponses();
        coll.add(c, 3);
        coll.add(b, 2);
        System.out.println("coll = " + coll);
        assert coll.size() == 3;
        assert coll.hasAllResponses();
    }

    public void testAsyncAdd() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a, 1);
        Map<Address, ? super Integer> map=cons.map();
        assert map == null;
        coll.add(c, 3);
        assert (map=cons.map()) == null;
        coll.add(b, 2);
        assert (map=cons.map()) != null;
        assert map.size() == 3 && map.values().stream().filter(Objects::nonNull).count() == 3;
    }

    public void testRemove() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a,1);
        coll.add(b,2);
        coll.add(c,3);
        assert coll.hasAllResponses();
        Map<Address, ? super Integer> map=cons.map();
        assert map != null;
        assert map.size() == 3 && map.values().stream().filter(Objects::nonNull).count() == 3;
        coll.remove(b);
        assert coll.size() == 2 && coll.hasAllResponses();
        map=cons.map();
        assert map != null;
        assert map.size() == 2 && map.values().stream().filter(Objects::nonNull).count() == 2;
    }

    public void testRemove2() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a,1);
        coll.add(b,2);
        coll.remove(c);
        assert coll.hasAllResponses();
        Map<Address, ? super Integer> map=cons.map();
        assert map != null;
        assert map.size() == 2 && map.values().stream().filter(Objects::nonNull).count() == 2;
    }

    public void testRemove3() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a,1);
        coll.add(b,2);
        coll.remove(List.of(b,c));
        assert coll.hasAllResponses();
        Map<Address, ? super Integer> map=cons.map();
        assert map != null;
        assert map.size() == 1 && map.values().stream().filter(Objects::nonNull).count() == 1;
    }

    public void testRetainAll() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a,1);
        coll.add(b,2);
        coll.retainAll(List.of(a,b));
        assert coll.hasAllResponses();
        Map<Address, ? super Integer> map=cons.map();
        assert map != null;
        assert map.size() == 2 && map.values().stream().filter(Objects::nonNull).count() == 2;
    }

    public void testReset() {
        MyConsumer<Integer> cons=new MyConsumer<>();
        AsyncResponseCollector<Integer> coll=new AsyncResponseCollector<Integer>(a, b, c).thenAccept(cons);
        coll.add(a,1);
        coll.add(b,2);
        coll.add(c,3);
        assert coll.hasAllResponses();
        Map<Address, ? super Integer> map=cons.map();
        assert map != null;
        assert map.size() == 3 && map.values().stream().filter(Objects::nonNull).count() == 3;
        coll.reset(a,b);
        coll.add(a,1);
        coll.add(b,2);
        assert coll.hasAllResponses();
        map=cons.map();
        assert map != null;
        assert map.size() == 2 && map.values().stream().filter(Objects::nonNull).count() == 2;
    }

    public void testAddNonExistentKeys() {
        ResponseCollector<Integer> coll=new ResponseCollector<>(a, b);
        coll.add(a, 1);
        System.out.println("coll = " + coll);
        assert coll.size() == 2;
        assert !coll.hasAllResponses();
        coll.add(c, 3); // will get dropped
        coll.add(b, 2);
        System.out.println("coll = " + coll);
        assert coll.size() == 2;
        assert coll.hasAllResponses();
    }

    public void testWaitForAllResponses() {
        final ResponseCollector<Integer> coll=new ResponseCollector<>(a, b, c);
        boolean rc=coll.waitForAllResponses(500);
        assert !rc;

        new Thread(() -> {
            coll.add(a, 1);
            Util.sleep(500);
            coll.add(b, 2);
            coll.add(c, 3);
        }).start();

        rc=coll.waitForAllResponses(5000);
        System.out.println("coll = " + coll);
        assert rc;
        assert coll.hasAllResponses();
    }

    public void testWaitForAllResponsesAndTimeout() {
        final ResponseCollector<Integer> coll=new ResponseCollector<>(a, b, c);

        new Thread(() -> {
            coll.add(a, 1);
            Util.sleep(1000);
            coll.add(b, 2);
            Util.sleep(1000);
            coll.add(c, 3);
        }).start();

        boolean rc=coll.waitForAllResponses(400);
        System.out.println("coll = " + coll);
        assert !rc;
        assert !coll.hasAllResponses() : "collector had all responses (not expected)";
    }

    public void testWaitForAllResponsesAndReset() {
        final ResponseCollector<Integer> coll=new ResponseCollector<>(a, b, c);

        new Thread(() -> {
            Util.sleep(1000);
            coll.add(a, 1);
            coll.reset();
        }).start();

        boolean rc=coll.waitForAllResponses(5000);
        System.out.println("coll = " + coll);
        assert rc;
        assert coll.hasAllResponses();
    }

    public void testWaitForAllResponsesAndGetResults() throws InterruptedException {
        final ResponseCollector<Integer> coll=new ResponseCollector<>(a, b, c);

        coll.add(a, 1); coll.add(b, 2); coll.add(c, 3);
        Map<Address, Integer> results=coll.getResults();
        System.out.println("results = " + results);

        Thread thread=new Thread(() -> coll.reset()); thread.start();

        thread.join();
        System.out.println("results = " + results);
        assert coll.size() == 0;
    }

    protected static class MyConsumer<T> implements Consumer<Map<Address,? super T>> {
        protected Map<Address,? super T> map;

        public Map<Address,? super T> map() {return map;}

        @Override
        public void accept(Map<Address,? super T> addressMap) {
            map=addressMap;
        }
    }



}