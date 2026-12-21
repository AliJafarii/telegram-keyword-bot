import { Column, Entity, Index, JoinColumn, ManyToOne, PrimaryColumn } from 'typeorm';
import { MediaWorkEntity } from './media-work.entity';

@Entity({ name: 'media_external_id' })
export class MediaExternalIdEntity {
  @PrimaryColumn({ type: 'text' })
  source!: string;

  @PrimaryColumn({ type: 'text' })
  external_id!: string;

  @Index()
  @Column({ name: 'work_id', type: 'bigint' })
  work_id!: string;

  @ManyToOne(() => MediaWorkEntity, (work) => work.external_ids, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'work_id' })
  work?: MediaWorkEntity;
}
