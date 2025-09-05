package com.reprocess.errors;

import jakarta.persistence.*;
import lombok.Data;

@Entity
@Table(name = "error_table")
@Data
public class ErrorRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String errorMessage;

    private String otherField;

    private boolean processed;


}
