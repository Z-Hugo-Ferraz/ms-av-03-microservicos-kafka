package br.com.sensato.technical.controller;
import br.com.sensato.technical.dto.*;
import br.com.sensato.technical.service.ChamadoTecnicoService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.web.bind.annotation.*;
@RestController
@RequestMapping("/api/chamados/tecnico")
public class ChamadoTecnicoController {
 private final ChamadoTecnicoService service;
 public ChamadoTecnicoController(ChamadoTecnicoService service) { this.service=service; }
 @Operation(summary="Atualizar dados técnicos do chamado", responses={@ApiResponse(responseCode="200",description="Atualizado"),@ApiResponse(responseCode="400",description="Entrada inválida"),@ApiResponse(responseCode="404",description="Chamado inexistente")})
 @PutMapping("/{id}") ChamadoTecnicoResposta atualizar(@PathVariable long id, @Valid @RequestBody ChamadoTecnicoRequest r) { return service.atualizar(id, r); }
 @Operation(summary="Consultar chamado técnico", responses={@ApiResponse(responseCode="200",description="Chamado"),@ApiResponse(responseCode="400",description="ID inválido"),@ApiResponse(responseCode="404",description="Chamado inexistente")})
 @GetMapping("/{id}") ChamadoTecnicoResposta buscar(@PathVariable long id) { return service.buscar(id); }
 @Operation(summary="Listar chamados técnicos", responses=@ApiResponse(responseCode="200",description="Lista"))
 @GetMapping List<ChamadoTecnicoResposta> listar() { return service.listar(); }
}
