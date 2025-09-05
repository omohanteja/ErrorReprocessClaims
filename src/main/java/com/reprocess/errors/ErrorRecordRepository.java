package com.reprocess.errors;

import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface ErrorRecordRepository extends JpaRepository<ErrorRecord, Long> {
    List<ErrorRecord> findByProcessedFalse();
    // RepositoryItemReader requires a method that accepts a Pageable parameter and returns a Slice/Page
    Slice<ErrorRecord> findByProcessedFalse(Pageable pageable);
}
