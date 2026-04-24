package com.products.kafkaservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.Builder;

@Data 
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ProductDto {
    private String name;
    private String description;
    private double price;
    private int quantity;
    private String category;
    private String image;
    private String subcategory;
    private String brand;
    private String supplier;
}
