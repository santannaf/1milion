package santannaf.demo.onemilion.entrypoint;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import santannaf.demo.onemilion.services.OneMillionService;

import java.util.Map;

@RestController
@RequestMapping("/v1/one-million")
public class OneMillionController {

    private static final Logger LOGGER = LoggerFactory.getLogger(OneMillionController.class);

    private final OneMillionService service;

    public OneMillionController(OneMillionService service) {
        this.service = service;
    }

    @PostMapping
    ResponseEntity<?> postRequest() {
        LOGGER.info("Received request");
        service.enqueue("My request", "Hello, world");
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/stats")
    Map<String, Object> stats() {
        return service.stats();
    }

    // command
    // ab -n 1000000 -c 100 -p /dev/null -T "application/json" http://localhost:8080/v1/one-million
}
