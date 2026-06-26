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

  const config = app.get(AppConfigService);

  // Hybrid app: HTTP + gRPC reads + a Kafka consumer. ratings is a thin post-saga service
  // (ratings allowed after the order COMPLETED) + an event reactor; it does not drive the
  // saga. Its consumer group is the service name.
  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.KAFKA,
      options: {
        client: { clientId: "ratings-service", brokers: config.kafkaBrokers },
        consumer: { groupId: ConsumerGroup.Ratings, allowAutoTopicCreation: true },
      },
    },
    { inheritAppConfig: true },
  );

  // gRPC server for the gateway's ratings + support calls.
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
    .setTitle("HotDrop — ratings-service (internal)")
    .setDescription("Internal service API. The public contract is exposed by the gateway.")
    .setVersion("1.0")
    .build();
  SwaggerModule.setup("docs", app, SwaggerModule.createDocument(app, swaggerConfig));

  await app.startAllMicroservices();
  await app.listen(config.port);
  Logger.log(`ratings-service listening on http://localhost:${config.port}`, "Bootstrap");
}

void bootstrap();