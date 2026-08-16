package br.com.api_estoque.repository;

import br.com.api_estoque.entity.Estoque;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Responsável pelo acesso aos dados do estoque.
 */
public interface EstoqueRepository extends JpaRepository<Estoque, Long> {
}