package br.com.sensato.financial.controller;

import br.com.sensato.financial.dto.ChamadoFinanceiroRequest;
import br.com.sensato.financial.dto.ChamadoFinanceiroResponse;
import br.com.sensato.financial.service.ChamadoFinanceiroService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/chamados/financeiro")
@Tag(name = "Chamados financeiros")
public class ChamadoFinanceiroController {
    private final ChamadoFinanceiroService service;

    public ChamadoFinanceiroController(ChamadoFinanceiroService service) {
        this.service = service;
    }

    @PutMapping("/{id}")
    @Operation(summary = "Complementa o chamado financeiro com os dados da fatura")
    public ChamadoFinanceiroResponse atualizar(@PathVariable Long id, @Valid @RequestBody ChamadoFinanceiroRequest req) {
        return service.atualizar(id, req);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Consulta um chamado financeiro pelo id")
    public ChamadoFinanceiroResponse buscar(@PathVariable Long id) {
        return service.buscar(id);
    }

    @GetMapping
    @Operation(summary = "Lista os chamados financeiros")
    public List<ChamadoFinanceiroResponse> listar() {
        return service.listar();
    }
}
