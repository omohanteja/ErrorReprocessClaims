package com.reprocess.errors;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jms.annotation.EnableJms;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.context.ApplicationContext;
import org.springframework.boot.CommandLineRunner;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;

@SpringBootApplication
@EnableJms
public class ErrorReprocessClaimsApplication {

	public static void main(String[] args) {
		SpringApplication.run(ErrorReprocessClaimsApplication.class, args);
	}

	/*@Bean
	public CommandLineRunner logJobs(ApplicationContext ctx) {
		return args -> {
			System.out.println("Registered job beans:");
			String[] jobBeans = ctx.getBeanNamesForType(org.springframework.batch.core.Job.class);
			for (String jobBean : jobBeans) {
				System.out.println("Job bean: " + jobBean);
			}
		};
	}*/

	@Bean
	public CommandLineRunner runJob(JobLauncher jobLauncher, Job conditionalJob) {
		return args -> {
			JobParameters jobParameters = new JobParametersBuilder()
				.addString("reprocessType", "kafka") // You can change this value as needed
				.toJobParameters();
			jobLauncher.run(conditionalJob, jobParameters);
		};
	}
}
