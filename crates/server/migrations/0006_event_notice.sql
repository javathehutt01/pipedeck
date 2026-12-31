-- O código do acontecimento que a origem avisou. O mesmo aviso, repetido depois de uma queda, entra uma vez só.
ALTER TABLE events ADD COLUMN notice TEXT;
