package com.ap1.event_driven_architecture_kafka.dto;

import java.util.Date;

public record PageEvent(Long pageId, String username, Date timestamp, Long duration) {
}