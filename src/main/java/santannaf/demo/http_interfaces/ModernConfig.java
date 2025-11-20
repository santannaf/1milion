package santannaf.demo.http_interfaces;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.support.RestClientHttpServiceGroupConfigurer;
import org.springframework.web.service.registry.ImportHttpServices;

@Configuration
@ImportHttpServices(types = {TodoModernService.class})
public class ModernConfig {
    @Bean
    RestClientHttpServiceGroupConfigurer groupConfigurer() {
        return groups -> {
            groups.forEachClient((_, builder) -> builder
                    .baseUrl("https://jsonplaceholder.typicode.com/")
                    .build());
        };
    }

    /*
     * Example configuring multiple groups
     * @ImportHttpServices(group = "jsonplaceholder", types = {TodoModernService.class})
     */
    @Deprecated
    RestClientHttpServiceGroupConfigurer multipleGroupConfigurer() {
        return groups -> {
            groups.filterByName("github")
                    .forEachClient((_, b) -> b
                            .baseUrl("https://api.github.com")
                            .defaultHeader("Accept", "application/vnd.github.v3+json")
                            .build()
                    );

            groups.filterByName("jsonplaceholder")
                    .forEachClient((_, b) -> b
                            .baseUrl("https://jsonplaceholder.typicode.com/")
                            .build()
                    );
        };
    }
}
