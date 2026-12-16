package udp.bigdata;

import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.topology.base.BaseRichSpout;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;

import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.util.*;
import java.util.regex.*;
import java.time.Duration;
import java.util.concurrent.locks.LockSupport;

/**
 * Actual Apache Storm local topology, with logical active replicas via direct routing.
 * All worker tasks are deployed once. This intentionally does not rebalance the cluster.
 */
public final class AdaptiveStorm {
    static final int HORIZON=10, HISTORY=60, PLAN=5;
    static final long NS=1_000_000_000L;
    static final String STREAM="events", BOLT="processor";
    static final Pattern ARRAY=Pattern.compile("\"predictions\"\\s*:\\s*\\[([^]]+)\\]");
    static final Pattern MODEL=Pattern.compile("\"selected_model\"\\s*:\\s*\"([^\"]+)\"");
    static final class Forecast {
        final double[] values; final String model;
        Forecast(double[] values,String model){this.values=values;this.model=model;}
    }
    static Forecast query(HttpClient client,String endpoint,int[] prior,double alpha,int capacity,int limit,int seed) throws Exception {
        String body="{\"samples\":"+Arrays.toString(prior)+",\"prediction_number\":10,\"alpha\":"+alpha+
                ",\"capacity\":"+capacity+",\"planning\":5,\"limit\":"+limit+",\"seed\":"+seed+"}";
        HttpRequest request=HttpRequest.newBuilder(URI.create(endpoint)).timeout(Duration.ofSeconds(4))
                .header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();
        HttpResponse<String> r=client.send(request,HttpResponse.BodyHandlers.ofString());
        if(r.statusCode()!=200)throw new IOException("HTTP "+r.statusCode());
        Matcher a=ARRAY.matcher(r.body()),m=MODEL.matcher(r.body());
        if(!a.find()||!m.find())throw new IOException("Invalid forecast response");
        double[] values=Arrays.stream(a.group(1).split(",")).mapToDouble(Double::parseDouble).toArray();
        if(values.length!=HORIZON||Arrays.stream(values).anyMatch(x->x<0||!Double.isFinite(x)))throw new IOException("Invalid forecast array");
        return new Forecast(values,m.group(1));
    }
    static int replicas(double predicted,long backlog,int capacity,int limit,int horizon,double reserve){
        return Math.max(1,Math.min(limit,(int)Math.ceil((Math.max(0,backlog)+(1+reserve)*predicted)/(capacity*(double)horizon))));
    }
    static int[] loadTrace(String file) throws IOException{
        List<String> rows=Files.readAllLines(Path.of(file));
        String[] header=rows.get(0).trim().split(",");
        int col=Arrays.asList(header).indexOf("events");
        if(col<0)throw new IllegalArgumentException("CSV requires events column");
        int[] trace=new int[rows.size()-1];
        for(int i=1;i<rows.size();i++){
            trace[i-1]=Integer.parseInt(rows.get(i).split(",")[col].trim());
            if(trace[i-1]<0)throw new IllegalArgumentException("Negative count");
        }
        return trace;
    }
    static PrintWriter writer(String dir,String filename,String header) throws IOException {
        PrintWriter p=new PrintWriter(Files.newBufferedWriter(Path.of(dir,filename)));
        p.println(header);p.flush();return p;
    }
    public static final class ReplaySpout extends BaseRichSpout {
        private final int[] trace;
        private final String dir,endpoint,policy;
        private final int limit,capacity,seconds,seed;
        private final double alpha,reserve;
        private transient SpoutOutputCollector out;
        private transient HttpClient http;
        private transient List<Integer> tasks;
        private transient PrintWriter decisions,acks,ticks;
        private transient HashSet<Long> outstanding;
        private long start, nextId, emitted, failed, acked, lastPlan, rr;
        private int sourceSecond,indexInSecond,controllerSecond,active;
        private double[] forecast;
        private String model,status;
        private boolean done;
        ReplaySpout(int[] trace,String dir,String endpoint,String policy,int limit,int capacity,int seconds,int seed,double alpha,double reserve){
            this.trace=trace;this.dir=dir;this.endpoint=endpoint;this.policy=policy;
            this.limit=limit;this.capacity=capacity;this.seconds=seconds;this.seed=seed;this.alpha=alpha;this.reserve=reserve;
        }
        @Override public void open(Map<String,Object> conf,TopologyContext context,SpoutOutputCollector collector){
            out=collector;http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
            tasks=new ArrayList<>(context.getComponentTasks(BOLT));Collections.sort(tasks);
            if(tasks.size()!=limit)throw new IllegalStateException("Expected "+limit+" tasks, got "+tasks.size());
            outstanding=new HashSet<>();
            try{
                decisions=writer(dir,"decisions.csv","second,policy,model,forecast_events,backlog,active_replicas,api_ms,status");
                acks=writer(dir,"acks.csv","event_id,status,ack_ns");
                ticks=writer(dir,"ticks.csv","second,offered,emitted_total,acked_total,failed_total,pending,active_replicas");
            }catch(IOException e){throw new UncheckedIOException(e);}
            start=System.nanoTime()+3*NS;
            sourceSecond=0;controllerSecond=-1;active=1;lastPlan=-1;model="Basic";status="warmup";
            nextId=0;rr=0;emitted=0;failed=0;acked=0;
        }
        void plan(int s){
            long ms=0;
            if(s%HORIZON==0){
                long before=System.nanoTime();
                int absolute=HISTORY+s;
                int[] history=Arrays.copyOfRange(trace,absolute-HISTORY,absolute);
                try{
                    Forecast f=query(http,endpoint,history,alpha,capacity,limit,seed);
                    forecast=f.values;model=f.model;status="ok";
                }catch(Exception e){
                    forecast=new double[HORIZON];
                    for(int i=0;i<HORIZON;i++)forecast[i]=history[HISTORY-HORIZON+i];
                    model="Basic";status="fallback";
                    System.err.println("Selector fallback: "+e);
                }
                ms=(System.nanoTime()-before)/1_000_000;
            }
            int chunk=Math.min(PLAN,seconds-s);
            int offset=s%HORIZON;
            double sum=0;
            for(int i=offset;i<offset+chunk;i++)sum+=forecast[i];
            // Include pending acknowledged tuples and the generated-but-not-dispatched backlog.
            long waiting=0;
            for(int i=sourceSecond;i<s;i++){
                waiting+=trace[HISTORY+i]-(i==sourceSecond?indexInSecond:0);
            }
            long backlog=outstanding.size()+waiting;
            active=replicas(sum,backlog,capacity,limit,chunk,reserve);
            decisions.printf(Locale.ROOT,"%d,%s,%s,%.3f,%d,%d,%d,%s%n",s,policy,model,sum,backlog,active,ms,status);
            decisions.flush();lastPlan=s;
        }
        @Override public void nextTuple(){
            if(done){LockSupport.parkNanos(1_000_000);return;}
            long now=System.nanoTime();
            if(now<start){LockSupport.parkNanos(1_000_000);return;}
            int elapsed=(int)((now-start)/NS);
            // Current second of offered workload; selector only receives previously elapsed intervals.
            int observed=Math.min(elapsed,seconds-1);
            while(controllerSecond<observed){
                controllerSecond++;
                if(controllerSecond%PLAN==0) plan(controllerSecond);
                ticks.printf(Locale.ROOT,"%d,%d,%d,%d,%d,%d,%d%n",controllerSecond,
                    trace[HISTORY+controllerSecond],emitted,acked,failed,outstanding.size(),active);
                ticks.flush();
            }
            now=System.nanoTime();
            // Emit evenly through each source second. If backpressured, preserve arrival times.
            while(sourceSecond<seconds && indexInSecond>=trace[HISTORY+sourceSecond]){
                sourceSecond++;indexInSecond=0;
            }
            if(sourceSecond<seconds){
                int count=trace[HISTORY+sourceSecond];
                long due=start+sourceSecond*NS+(count>0?(long)indexInSecond*NS/count:0);
                if(now>=due){
                    long id=nextId++;
                    int task=tasks.get((int)(rr++%active));
                    outstanding.add(id);
                    out.emitDirect(task,STREAM,new Values(id,sourceSecond,due,now),id);
                    indexInSecond++;emitted++;
                    return;
                }
            }
            if(elapsed>=seconds && ((sourceSecond>=seconds && outstanding.isEmpty()) || elapsed>=seconds+25)){
                try{
                    Files.writeString(Path.of(dir,"finished.txt"),String.format(Locale.ROOT,"emitted=%d%nacked=%d%nfailed=%d%npending=%d%nsource_second=%d%n",emitted,acked,failed,outstanding.size(),sourceSecond));
                }catch(IOException e){throw new UncheckedIOException(e);}
                acks.flush();ticks.flush();decisions.flush();done=true;
            }
            LockSupport.parkNanos(1_000_000);
        }
        @Override public void ack(Object id){
            long n=((Number)id).longValue();
            if(outstanding.remove(n)){acked++;acks.printf(Locale.ROOT,"%d,ack,%d%n",n,System.nanoTime());}
        }
        @Override public void fail(Object id){
            long n=((Number)id).longValue();
            if(outstanding.remove(n)){failed++;acks.printf(Locale.ROOT,"%d,fail,%d%n",n,System.nanoTime());}
            // No replay for this performance benchmark; failed/missing events are reported.
        }
        @Override public void declareOutputFields(OutputFieldsDeclarer d){
            d.declareStream(STREAM,true,new Fields("id","second","scheduled_ns","emitted_ns"));
        }
        @Override public void close(){if(decisions!=null)decisions.close();if(ticks!=null)ticks.close();if(acks!=null)acks.close();}
    }
    public static final class ProcessingBolt extends BaseRichBolt {
        private final String dir;private final long serviceNs;
        private transient OutputCollector out;private transient PrintWriter log;
        private int task;private int sinceFlush;
        ProcessingBolt(String dir,int serviceMs){this.dir=dir;this.serviceNs=serviceMs*1_000_000L;}
        @Override public void prepare(Map<String,Object> conf,TopologyContext context,OutputCollector collector){
            out=collector;task=context.getThisTaskId();
            try{log=writer(dir,"events-"+task+".csv","id,second,scheduled_ns,emitted_ns,completed_ns,task");}
            catch(IOException e){throw new UncheckedIOException(e);}
        }
        @Override public void execute(Tuple tuple){
            long scheduled=tuple.getLongByField("scheduled_ns"),emitted=tuple.getLongByField("emitted_ns");
            // Controlled service time at one real Storm executor; not measured application CPU demand.
            long until=System.nanoTime()+serviceNs;
            while(System.nanoTime()<until)LockSupport.parkNanos(Math.max(1,until-System.nanoTime()));
            long completed=System.nanoTime();
            log.printf(Locale.ROOT,"%d,%d,%d,%d,%d,%d%n",tuple.getLongByField("id"),tuple.getIntegerByField("second"),scheduled,emitted,completed,task);
            log.flush();if(log.checkError())throw new IllegalStateException("Event log write failed");
            out.ack(tuple);
        }
        @Override public void declareOutputFields(OutputFieldsDeclarer d){}
        @Override public void cleanup(){if(log!=null)log.close();}
    }
    public static void main(String[] args) throws Exception {
        if(args.length!=9)throw new IllegalArgumentException("trace.csv outdir endpoint policy seconds max_replicas service_ms alpha reserve");
        int[] trace=loadTrace(args[0]);String dir=Path.of(args[1]).toAbsolutePath().toString();
        String endpoint=args[2],policy=args[3];int seconds=Integer.parseInt(args[4]),limit=Integer.parseInt(args[5]),serviceMs=Integer.parseInt(args[6]);
        double alpha=Double.parseDouble(args[7]),reserve=Double.parseDouble(args[8]);
        if(seconds<10||trace.length<HISTORY+seconds||limit<1||serviceMs<1||serviceMs>1000||alpha<1||reserve<0)
            throw new IllegalArgumentException("Invalid run parameters or not enough history+evaluation rows");
        Files.createDirectories(Path.of(dir));
        if(Files.exists(Path.of(dir,"finished.txt")))throw new IllegalArgumentException("Choose a fresh output dir");
        int capacity=1000/serviceMs;
        Files.writeString(Path.of(dir,"config.txt"),String.format(Locale.ROOT,"policy=%s%nseconds=%d%nhistory=%d%nmax_replicas=%d%nservice_ms=%d%ncapacity=%d%nalpha=%.2f%nreserve=%.2f%ntrace=%s%n",policy,seconds,HISTORY,limit,serviceMs,capacity,alpha,reserve,args[0]));
        try(PrintWriter w=writer(dir,"offered.csv","second,events")){
            for(int i=0;i<seconds;i++)w.printf("%d,%d%n",i,trace[HISTORY+i]);
        }
        TopologyBuilder b=new TopologyBuilder();
        b.setSpout("source",new ReplaySpout(trace,dir,endpoint,policy,limit,capacity,seconds,101,alpha,reserve),1);
        b.setBolt(BOLT,new ProcessingBolt(dir,serviceMs),limit).setNumTasks(limit).directGrouping("source",STREAM);
        Config conf=new Config();conf.setDebug(false);conf.setNumWorkers(1);conf.setNumAckers(1);conf.setMessageTimeoutSecs(20);
        conf.setMaxSpoutPending(100000);
        String name="mmp-local-"+System.currentTimeMillis();
        try(LocalCluster cluster=new LocalCluster()){
            cluster.submitTopology(name,conf,b.createTopology());
            long deadline=System.nanoTime()+(seconds+70L)*NS;
            while(!Files.exists(Path.of(dir,"finished.txt"))&&System.nanoTime()<deadline)Thread.sleep(250);
            if(!Files.exists(Path.of(dir,"finished.txt")))throw new IllegalStateException("Timed out waiting for spout completion");
            Thread.sleep(1500);
            cluster.killTopology(name);
        }
        System.out.println("FINISHED "+dir);
        System.exit(0); // LocalCluster can leave non-daemon service threads in Java 21.
    }
}
