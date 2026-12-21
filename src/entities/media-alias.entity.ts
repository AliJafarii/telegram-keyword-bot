import { Column, Entity, Index, JoinColumn, ManyToOne, PrimaryGeneratedColumn } from 'typeorm';
import { MediaWorkEntity } from './media-work.entity';

@Entity({ name: 'media_alias' })
@Index('idx_media_alias_active_norm', ['norm'], { where: 'active' })
@Index('idx_media_alias_active_compact', ['compact'], { where: 'active' })
@Index('idx_media_alias_active_skeleton', ['skeleton'], { where: 'active' })
@Index('idx_media_alias_active_latin_compact', ['latin_compact'], { where: 'active' })
@Index('idx_media_alias_active_latin_skeleton', ['latin_skeleton'], { where: 'active' })
export class MediaAliasEntity {
  @PrimaryGeneratedColumn('increment', { type: 'bigint' })
  id!: string;

  @Index()
  @Column({ name: 'work_id', type: 'bigint' })
  work_id!: string;

  @Column({ type: 'text', nullable: true })
  text?: string | null;

  @Column({ type: 'text', nullable: true })
  lang?: string | null;

  @Column({ type: 'text', nullable: true })
  norm?: string | null;

  @Column({ type: 'text', nullable: true })
  compact?: string | null;

  @Column({ type: 'text', nullable: true })
  skeleton?: string | null;

  @Column({ type: 'text', nullable: true })
  latin_compact?: string | null;

  @Column({ type: 'text', nullable: true })
  latin_skeleton?: string | null;

  @Column({ type: 'text', nullable: true })
  source?: string | null;

  @Column({ type: 'text', nullable: true })
  source_ref?: string | null;

  @Column({ type: 'smallint', nullable: true })
  trust?: number | null;

  @Column({ type: 'boolean', default: true })
  active!: boolean;

  @Column({ type: 'timestamptz', default: () => 'CURRENT_TIMESTAMP' })
  created_at!: Date;

  @Column({ type: 'timestamptz', default: () => 'CURRENT_TIMESTAMP' })
  updated_at!: Date;

  @ManyToOne(() => MediaWorkEntity, (work) => work.aliases, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'work_id' })
  work?: MediaWorkEntity;
}
