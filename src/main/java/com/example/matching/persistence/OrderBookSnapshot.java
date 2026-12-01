package com.example.matching.persistence;

import com.example.matching.domain.Order;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class OrderBookSnapshot {

    private long processedCount;
    private Long lastAppliedSequence;
    private int formatVersion;
    private List<Order> openOrders = new ArrayList<>();
    private List<Order> allOrders;
}
