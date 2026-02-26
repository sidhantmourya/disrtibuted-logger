package com.example.order;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/order")
public class OrderController {

    private static final Logger logger = LoggerFactory.getLogger(OrderController.class);

    @GetMapping("/{id}")
    public Map<String, String> getOrder(@PathVariable("id") String id) {
        logger.info("Fetching order with id: {}", id);

        if ("error".equals(id)) {
            logger.error("Simulation of an error for order: {}", id);
            throw new RuntimeException("Simulated Backend Error");
        }

        logger.debug("Debugging details for order: {}", id);

        return Map.of("id", id, "status", "CONFIRMED");
    }

    @PostMapping
    public Map<String, String> createOrder(@RequestBody Map<String, Object> order) {
        logger.info("Creating new order: {}", order);
        return Map.of("status", "CREATED");
    }
}
