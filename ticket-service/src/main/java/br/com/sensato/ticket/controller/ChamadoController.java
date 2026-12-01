package br.com.sensato.ticket.controller;

import br.com.sensato.ticket.dto.ChamadoRequest;
import br.com.sensato.ticket.dto.ChamadoResponse;
import br.com.sensato.ticket.dto.HistoricoResponse;
import br.com.sensato.ticket.service.ChamadoService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/chamados")
public class ChamadoController {
    private final ChamadoService service;

    public ChamadoController(ChamadoService service) {
        this.service = service;
    }

    @PostMapping
    ResponseEntity<ChamadoResponse> abrir(@Valid @RequestBody ChamadoRequest request) {
        ChamadoResponse c = service.abrir(request);
        return ResponseEntity.created(URI.create("/api/chamados/" + c.id())).body(c);
    }

    @GetMapping("/{id}")
    ChamadoResponse buscar(@PathVariable long id) {
        return service.buscar(id);
    }

    @GetMapping
    List<ChamadoResponse> listar() {
        return service.listar();
    }

    @GetMapping("/{id}/historico")
    List<HistoricoResponse> historico(@PathVariable long id) {
        return service.historico(id);
    }
}
