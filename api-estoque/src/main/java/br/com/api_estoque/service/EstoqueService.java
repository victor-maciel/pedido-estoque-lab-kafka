package br.com.api_estoque.service;

import br.com.api_estoque.dto.request.EstoqueRequest;
import br.com.api_estoque.dto.response.EstoqueResponse;
import br.com.api_estoque.entity.Estoque;
import br.com.api_estoque.exception.ResourceNotFoundException;
import br.com.api_estoque.mapper.EstoqueMapper;
import br.com.api_estoque.repository.EstoqueRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Contém as regras de negócio relacionadas ao estoque.
 */
@Service
@RequiredArgsConstructor
public class EstoqueService {

    private final EstoqueRepository estoqueRepository;
    private final EstoqueMapper estoqueMapper;

    /**
     * Cadastra um novo produto no estoque.
     */
    public EstoqueResponse criar(EstoqueRequest request) {

        Estoque estoque = estoqueMapper.toEntity(request);

        estoque.setDataAtualizacao(LocalDateTime.now());

        Estoque estoqueSalvo = estoqueRepository.save(estoque);

        return estoqueMapper.toResponse(estoqueSalvo);
    }

    /**
     * Busca um item do estoque pelo seu identificador.
     *
     * @throws ResourceNotFoundException caso o item não exista.
     */
    public EstoqueResponse buscarPorId(Long id) {

        Estoque estoque = estoqueRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Estoque não encontrado: " + id));

        return estoqueMapper.toResponse(estoque);
    }

    /**
     * Retorna todos os itens cadastrados no estoque.
     */
    public List<EstoqueResponse> listar() {

        return estoqueRepository.findAll()
                .stream()
                .map(estoqueMapper::toResponse)
                .toList();
    }

    /**
     * Atualiza os dados de um item existente no estoque.
     */
    public EstoqueResponse atualizar(Long id, EstoqueRequest request) {

        Estoque estoque = estoqueRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Estoque não encontrado: " + id));

        estoque.setProduto(request.produto());
        estoque.setQuantidade(request.quantidade());
        estoque.setDataAtualizacao(LocalDateTime.now());

        Estoque estoqueAtualizado = estoqueRepository.save(estoque);

        return estoqueMapper.toResponse(estoqueAtualizado);
    }

    /**
     * Remove um item existente do estoque.
     */
    public void excluir(Long id) {

        Estoque estoque = estoqueRepository.findById(id)
                .orElseThrow(() ->
                        new ResourceNotFoundException(
                                "Estoque não encontrado: " + id));

        estoqueRepository.delete(estoque);
    }
}