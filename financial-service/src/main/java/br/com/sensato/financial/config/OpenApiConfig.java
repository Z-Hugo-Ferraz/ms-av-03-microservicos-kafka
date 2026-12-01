package br.com.sensato.financial.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {
    @Bean
    OpenAPI openApi() {
        return new OpenAPI().info(new Info().title("financial-service")
                .description("Chamados financeiros: consumo de chamado-financeiro e complemento por PUT")
                .version("0.0.1"));
    }
}
