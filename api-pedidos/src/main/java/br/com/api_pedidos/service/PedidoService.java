package br.com.api_pedidos.service;

import br.com.api_pedidos.dto.request.PedidoRequest;
import br.com.api_pedidos.dto.response.PedidoResponse;
import br.com.api_pedidos.entity.Pedido;
import br.com.api_pedidos.enums.StatusPedido;
import br.com.api_pedidos.event.PedidoCriado;
import br.com.api_pedidos.exception.ResourceNotFoundException;
import br.com.api_pedidos.mapper.PedidoMapper;
import br.com.api_pedidos.producer.PedidoProducer;
import br.com.api_pedidos.repository.PedidoRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;

/*
 * Responsável pelas regras de negócio relacionadas aos pedidos.
 *
 * Após criar o pedido no banco, publica um evento no Kafka
 * para permitir que outros serviços reajam à criação do pedido.
 */
@Service
@RequiredArgsConstructor
public class PedidoService {

    private final PedidoRepository pedidoRepository;
    private final PedidoMapper pedidoMapper;
    private final PedidoProducer pedidoProducer;

    /**
     * Cria um novo pedido.
     */
    public PedidoResponse criar(PedidoRequest request) {

        Pedido pedido = pedidoMapper.toEntity(request);

        pedido.setStatus(StatusPedido.PENDENTE);
        pedido.setDataCriacao(LocalDateTime.now());

        Pedido pedidoSalvo = pedidoRepository.save(pedido);

        PedidoCriado evento = new PedidoCriado(
                pedidoSalvo.getId(),
                pedidoSalvo.getCliente(),
                pedidoSalvo.getProduto(),
                pedidoSalvo.getQuantidade()
        );

        pedidoProducer.enviar(evento);

        return pedidoMapper.toResponse(pedidoSalvo);
    }

    /**
     * Busca um pedido pelo seu identificador.
     *
     * @throws ResourceNotFoundException caso o pedido não exista.
     */
    public PedidoResponse buscarPorId(Long id) {

        Pedido pedido = pedidoRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Pedido não encontrado: " + id));

        return pedidoMapper.toResponse(pedido);
    }

    /**
     * Retorna todos os pedidos cadastrados.
     */
    public List<PedidoResponse> listar() {

        return pedidoRepository.findAll()
                .stream()
                .map(pedidoMapper::toResponse)
                .toList();
    }

    /**
     * Atualiza os dados de um pedido existente.
     */
    public PedidoResponse atualizar(Long id, PedidoRequest request) {

        Pedido pedido = pedidoRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Pedido não encontrado: " + id));

        pedido.setCliente(request.cliente());
        pedido.setProduto(request.produto());
        pedido.setQuantidade(request.quantidade());

        Pedido pedidoAtualizado = pedidoRepository.save(pedido);

        return pedidoMapper.toResponse(pedidoAtualizado);
    }

    /**
     * Remove um pedido existente.
     */
    public void excluir(Long id) {

        Pedido pedido = pedidoRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Pedido não encontrado: " + id));

        pedidoRepository.delete(pedido);
    }

}