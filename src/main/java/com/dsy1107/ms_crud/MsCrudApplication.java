package com.dsy1107.ms_crud;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class MsCrudApplication {

	public static void main(String[] args) {
		SpringApplication.run(MsCrudApplication.class, args);
	}

}
