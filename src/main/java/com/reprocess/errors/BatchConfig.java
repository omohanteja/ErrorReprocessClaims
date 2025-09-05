package com.reprocess.errors;

import org.springframework.batch.core.*;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.flow.FlowExecutionStatus;
import org.springframework.batch.core.job.flow.JobExecutionDecider;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.batch.item.data.builder.RepositoryItemReaderBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.domain.Sort;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.Collections;

@Configuration
@EnableBatchProcessing
public class BatchConfig {

    @Autowired
    private ErrorRecordRepository repository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Value("${kafka.topic.errorRecords:errorTopic}")
    private String kafkaTopic;

    @Bean
    public ItemReader<ErrorRecord> reader() {
        return new RepositoryItemReaderBuilder<ErrorRecord>()
                .repository(repository)
                .methodName("findByProcessedFalse")
                .pageSize(10)
                .saveState(false)
                .sorts(Collections.singletonMap("id", Sort.Direction.ASC))
                .build();
    }

    @Bean
    public ItemProcessor<ErrorRecord, ErrorRecord> processor() {
        return item -> {
            System.out.println("Processing item: " + item);
            return item;
        };
    }

    // Writer for ActiveMQ
    @Bean
    public ItemWriter<ErrorRecord> activeMQWriter() {
        return items -> {
            System.out.println("ActiveMQ Writer called with items: " + items.size());
            for (ErrorRecord record : items) {
//                jmsTemplate.convertAndSend("errorQueue", record.getErrorMessage());
//                record.setProcessed(true);
//                repository.save(record);
            }
        };
    }

    // Writer for Kafka
    @Bean
    public ItemWriter<ErrorRecord> kafkaWriter() {
        return items -> {
            System.out.println("Kafka Writer called with items: " + items.size());
            for (ErrorRecord record : items) {
                //kafkaTemplate.send(kafkaTopic, record.getErrorMessage());
                //record.setProcessed(true);
                //repository.save(record);
            }
        };
    }

    // Step for ActiveMQ
    @Bean
    public Step messageQueueStep() {
        System.out.println("Creating messageQueueStep");
        return new StepBuilder("messageQueueStep", jobRepository)
                .<ErrorRecord, ErrorRecord>chunk(10, transactionManager)
                .reader(reader())
                .processor(processor())
                .writer(activeMQWriter())
                .listener(new StepExecutionListener() {
                    @Override
                    public void beforeStep(StepExecution stepExecution) {
                        System.out.println("Starting messageQueueStep execution");
                    }
                    @Override
                    public ExitStatus afterStep(StepExecution stepExecution) {
                        System.out.println("Finished messageQueueStep execution");
                        return ExitStatus.COMPLETED;
                    }
                })
                .build();
    }

    // Step for Kafka
    @Bean
    public Step kafkaStep() {
        System.out.println("Creating kafkaStep");
        return new StepBuilder("kafkaStep", jobRepository)
                .<ErrorRecord, ErrorRecord>chunk(10, transactionManager)
                .reader(reader())
                .processor(processor())
                .writer(kafkaWriter())
                .listener(new StepExecutionListener() {
                    @Override
                    public void beforeStep(StepExecution stepExecution) {
                        System.out.println("Starting kafkaStep execution");
                    }
                    @Override
                    public ExitStatus afterStep(StepExecution stepExecution) {
                        System.out.println("Finished kafkaStep execution");
                        return ExitStatus.COMPLETED;
                    }
                })
                .build();
    }

    // Job with conditional step flow
    @Bean
    public Job conditionalJob(JobExecutionListener jobExecutionListener) {
        return new JobBuilder("conditionalJob", jobRepository)
                .listener(jobExecutionListener)
                .start(decider())
                .on("KAFKA").to(kafkaStep()).on("*").end()
                .from(decider())
                .on("MESSAGEQUEUE").to(messageQueueStep()).on("*").end()
                .from(decider())
                .on("BOTH").to(messageQueueStep())
                .next(kafkaStep())
                .on("*").end()
                .end()
                .build();
    }

    // JobExecutionDecider to control flow based on reprocessType
    @Bean
    public JobExecutionDecider decider() {
        return (jobExecution, stepExecution) -> {
            String reprocessType = jobExecution.getJobParameters().getString("reprocessType", "");
            System.out.println("Decider received reprocessType: " + reprocessType); // Debug log
            if ("kafka".equalsIgnoreCase(reprocessType)) {
                return new FlowExecutionStatus("KAFKA");
            } else if ("messagequeue".equalsIgnoreCase(reprocessType)) {
                return new FlowExecutionStatus("MESSAGEQUEUE");
            } else {
                return new FlowExecutionStatus("BOTH");
            }
        };
    }

    @Bean
    public JobExecutionListener jobExecutionListener() {
        return new JobExecutionListener() {
            @Override
            public void beforeJob(JobExecution jobExecution) {
                System.out.println("Job started: " + jobExecution.getJobInstance().getJobName());
            }

            @Override
            public void afterJob(JobExecution jobExecution) {
                System.out.println("Job finished: " + jobExecution.getJobInstance().getJobName());
            }
        };
    }

}
