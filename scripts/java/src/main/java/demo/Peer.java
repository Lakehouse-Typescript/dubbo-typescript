package demo;

import com.google.protobuf.StringValue;
import org.apache.dubbo.config.*;
import org.apache.dubbo.config.bootstrap.DubboBootstrap;

public final class Peer {
    public static final class Provider implements Greeter {
        public String greet(String name, int count) { return name.repeat(count); }
    }
    public static final class EchoProvider implements Echo {
        public StringValue echo(StringValue value) { return StringValue.of("Java " + value.getValue()); }
        public StringValue echoJson(StringValue value) { return echo(value); }
    }
    public static void main(String[] args) throws Exception {
        var application = new ApplicationConfig("triple-interop");
        application.setQosEnable(false);
        var service = new ServiceConfig<Greeter>();
        service.setInterface(Greeter.class);
        service.setRef(new Provider());
        service.setGroup("blue");
        service.setVersion("2.0");
        var echo = new ServiceConfig<Echo>();
        echo.setInterface(Echo.class);
        echo.setRef(new EchoProvider());
        echo.setParameters(java.util.Map.of("tri.content-types", "application/grpc+proto,application/grpc+json"));
        var client = new ReferenceConfig<Echo>();
        client.setInterface(Echo.class);
        client.setInjvm(false);
        var jsonMethod = new MethodConfig();
        jsonMethod.setName("echoJson");
        jsonMethod.setContentType("application/grpc+json");
        client.setMethods(java.util.List.of(jsonMethod));
        client.setRetries(0);
        client.setTimeout(8000);
        client.setUrl("tri://localhost.:" + args[1] + "/demo.Echo");
        var bootstrap = DubboBootstrap.getInstance()
            .application(application)
            .registry(new RegistryConfig("N/A"))
            .protocol(new ProtocolConfig("tri", Integer.parseInt(args[0])))
            .service(service).service(echo).reference(client);
        try {
            bootstrap.start();
            var reply = client.get().echo(StringValue.of("東京"));
            if (!reply.getValue().equals("TypeScript 東京")) throw new AssertionError(reply);
            var jsonReply = client.get().echoJson(StringValue.of("東京"));
            if (!jsonReply.getValue().equals("TypeScript 東京")) throw new AssertionError(jsonReply);
            System.out.println("READY");
            System.in.read();
        } finally {
            bootstrap.stop();
        }
    }
}
