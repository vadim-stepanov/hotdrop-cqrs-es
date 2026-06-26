import "./load-env";
import "./tracing";
import { Logger } from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { MicroserviceOptions, Transport } from "@nestjs/microservices";
import { DocumentBuilder, SwaggerModule } from "@nestjs/swagger";
import { ConsumerGroup } from "@hotdrop/contracts";
import { AppModule } from "./app.module";
import { configureApp } from "./app.setup";
import { AppConfigService } from "./config/config.service";

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule, { bufferLogs: false });
  configureApp(app);

  const config = app.get(AppConfigService);

  // Hybrid app: thin HTTP surface (health) + a Kafka consumer. dispatch-service is an
  // emulated event reactor (gig couriers) — it reacts to the process manager's commands and
  // emits its own result events. Its consumer group is the service name.
  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.KAFKA,
      options: {
        client: { clientId: "dispatch-service", brokers: config.kafkaBrokers },
        consumer: { groupId: ConsumerGroup.Dispatch, allowAutoTopicCreation: true },
      },
    },
    { inheritAppConfig: true },
  );

  const swaggerConfig = new DocumentBuilder()
    .setTitle("HotDrop — dispatch-service (internal)")
    .setDescription("Internal service API. The public contract is exposed by the gateway.")
    .setVersion("1.0")
    .build();
  SwaggerModule.setup("docs", app, SwaggerModule.createDocument(app, swaggerConfig));

  await app.startAllMicroservices();
  await app.listen(config.port);
  Logger.log(`dispatch-service listening on http://localhost:${config.port}`, "Bootstrap");
}

void bootstrap();