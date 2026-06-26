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

  // Hybrid app: thin HTTP surface (health) + a Kafka consumer. payment-service is an
  // emulated event reactor — it reacts to saga events on the bus, no conductor commands it.
  // Its consumer group is the service name.
  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.KAFKA,
      options: {
        client: { clientId: "payment-service", brokers: config.kafkaBrokers },
        consumer: { groupId: ConsumerGroup.Payment, allowAutoTopicCreation: true },
      },
    },
    { inheritAppConfig: true },
  );

  const swaggerConfig = new DocumentBuilder()
    .setTitle("HotDrop — payment-service (internal)")
    .setDescription("Internal service API. The public contract is exposed by the gateway.")
    .setVersion("1.0")
    .build();
  SwaggerModule.setup("docs", app, SwaggerModule.createDocument(app, swaggerConfig));

  await app.startAllMicroservices();
  await app.listen(config.port);
  Logger.log(`payment-service listening on http://localhost:${config.port}`, "Bootstrap");
}

void bootstrap();