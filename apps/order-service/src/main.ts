import "./load-env";
import "./tracing";
import { Logger } from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { GrpcOptions, MicroserviceOptions, Transport } from "@nestjs/microservices";
import { DocumentBuilder, SwaggerModule } from "@nestjs/swagger";
import { ConsumerGroup } from "@hotdrop/contracts";
import { AppModule } from "./app.module";
import { configureApp } from "./app.setup";
import { AppConfigService } from "./config/config.service";

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule, { bufferLogs: false });
  configureApp(app);
  app.enableShutdownHooks(); // close the Mongo client + ES subscriptions on shutdown

  const config = app.get(AppConfigService);

  // Hybrid app: HTTP (health + internal docs) + a Kafka consumer for the saga RESULT events the
  // CRUD participants emit + a gRPC server for the gateway's order command/query calls. The
  // event-sourcing machinery (aggregate, process-manager, projector) runs inside via EventStoreDB
  // subscriptions; the gateway never talks to it directly.
  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.KAFKA,
      options: {
        client: { clientId: "order-service", brokers: config.kafkaBrokers },
        consumer: { groupId: ConsumerGroup.Order, allowAutoTopicCreation: true },
      },
    },
    { inheritAppConfig: true },
  );

  app.connectMicroservice<GrpcOptions>({
    transport: Transport.GRPC,
    options: {
      package: "hotdrop",
      protoPath: require.resolve("@hotdrop/contracts/proto"),
      url: config.grpcUrl,
      loader: { keepCase: true },
    },
  });

  const swaggerConfig = new DocumentBuilder()
    .setTitle("HotDrop — order-service (internal)")
    .setDescription("Internal service API. The public contract is exposed by the gateway.")
    .setVersion("1.0")
    .build();
  SwaggerModule.setup("docs", app, SwaggerModule.createDocument(app, swaggerConfig));

  await app.startAllMicroservices();
  await app.listen(config.port);
  Logger.log(`order-service listening on http://localhost:${config.port}`, "Bootstrap");
}

void bootstrap();
