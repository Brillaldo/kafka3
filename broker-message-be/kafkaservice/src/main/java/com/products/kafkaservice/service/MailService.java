package com.products.kafkaservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class MailService {
    private final JavaMailSender mailSender;

    public void sendSuccessEmail(String to, String subject, String message) {
        sendEmail(to, "✅ ÉXITO: " + subject, message);
    }

    public void sendFailureEmail(String to, String subject, String error) {
        sendEmail(to, "❌ FALLO: " + subject, "Error: " + error);
    }

    private void sendEmail(String to, String subject, String body) {
        try {
            SimpleMailMessage message = new SimpleMailMessage();
            message.setTo(to);
            message.setSubject(subject);
            message.setText(body);
            mailSender.send(message);
            log.info("Correo enviado a {} con asunto: {}", to, subject);
        } catch (Exception e) {
            log.error("No se pudo enviar correo: {}", e.getMessage());
        }
    }
}
