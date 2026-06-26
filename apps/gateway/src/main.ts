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

  // Kafka consumer feeding the WebSocket tracking gateway: order status changes arrive here
  // and are pushed to subscribed clients. (socket.io shares the HTTP server / port.)
  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.KAFKA,
      options: {
        client: { clientId: "gateway", brokers: config.kafkaBrokers },
        consumer: { groupId: ConsumerGroup.Gateway, allowAutoTopicCreation: true },
      },
    },
    { inheritAppConfig: true },
  );

  // The PUBLIC contract Swagger. The contract test diffs this /docs-json
  // against docs/openapi.json.
  const swaggerConfig = new DocumentBuilder()
    .setTitle("HotDrop API")
    .setDescription("HotDrop — CQRS + Event Sourcing. The canonical REST contract.")
    .setVersion("1.0")
    .addBearerAuth({ type: "http", scheme: "bearer", description: "Emulated auth token." })
    .addApiKey({ type: "apiKey", name: "X-User-Id", in: "header" }, "X-User-Id")
    .build();
  SwaggerModule.setup("docs", app, SwaggerModule.createDocument(app, swaggerConfig));

  await app.startAllMicroservices();
  await app.listen(config.port);
  Logger.log(`gateway listening on http://localhost:${config.port}`, "Bootstrap");
}

void bootstrap();